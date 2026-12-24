// Package agent runs bounded, tool-calling LLM reasoning loops inside Temporal
// activities. Every tool exposed to the LLM is strictly READ-ONLY; the loop
// emits a typed proposal that deterministic Go code validates against Policy
// before any ledger write or payout can occur.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/llm"
)

// ErrMaxStepsExceeded stops runaway LLM loops cleanly.
var ErrMaxStepsExceeded = errors.New("agent: max reasoning steps exceeded")

// HTTPError classifies upstream LLM status codes for Temporal retry policies.
type HTTPError struct {
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("agent: HTTP %d: %s", e.StatusCode, e.Body)
}

// IsRetryable reports whether this upstream error is transient (429 / 5xx).
func (e *HTTPError) IsRetryable() bool {
	return e.StatusCode == http.StatusTooManyRequests || e.StatusCode >= 500
}

// Usage tracks cumulative token usage across all reasoning turns in one loop.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// RunResult holds the final output, tool trace, and token accounting.
type RunResult struct {
	Content string
	Trace   []Step
	Usage   Usage
}

// Tool is one read-only capability an agent can invoke during investigation.
type Tool struct {
	Name        string
	Description string
	Parameters  map[string]any // JSON Schema object
	Run         func(ctx context.Context, args json.RawMessage) (any, error)
}

// Step records one tool call in the agent's audit trace.
type Step struct {
	Step   int    `json:"step"`
	Tool   string `json:"tool"`
	Args   string `json:"args"`
	Result string `json:"result"`
}

// Runner drives a bounded OpenAI-compatible tool-calling loop with step limits,
// per-step tool-call caps, token accounting, and optional heartbeat callbacks.
type Runner struct {
	BaseURL         string
	APIKey          string
	Model           string
	MaxSteps        int
	MaxTokens       int
	MaxToolsPerStep int
	HTTP            *http.Client
	OnStep          func(ctx context.Context, step int) // e.g. activity.RecordHeartbeat
	// Reasoner, when set, drives each step through a native provider
	// (e.g. AnthropicTurnReasoner) instead of the OpenAI-compatible wire.
	Reasoner TurnReasoner
}

type chatMsg struct {
	Role         string          `json:"role"`
	Content      string          `json:"content,omitempty"`
	ToolCallID   string          `json:"tool_call_id,omitempty"`
	ToolCalls    []toolCall      `json:"tool_calls,omitempty"`
	ExtraContent json.RawMessage `json:"extra_content,omitempty"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
	ExtraContent json.RawMessage `json:"extra_content,omitempty"`
}

// Run executes up to MaxSteps of (think -> read-only tool call -> observe).
func (r *Runner) Run(ctx context.Context, systemPrompt, userPrompt string, tools []Tool) (string, []Step, error) {
	res, err := r.RunWithUsage(ctx, systemPrompt, userPrompt, tools)
	return res.Content, res.Trace, err
}

// RunWithUsage executes the bounded loop and also returns cumulative token usage.
func (r *Runner) RunWithUsage(ctx context.Context, systemPrompt, userPrompt string, tools []Tool) (RunResult, error) {
	if r == nil || (r.APIKey == "" && r.Reasoner == nil) {
		return RunResult{}, errors.New("agent: LLM not configured")
	}
	if r.Reasoner != nil {
		return r.runWithReasoner(ctx, systemPrompt, userPrompt, tools)
	}
	maxSteps := r.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 5
	}
	maxTokens := r.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 2048
	}
	maxToolsPerStep := r.MaxToolsPerStep
	if maxToolsPerStep <= 0 {
		maxToolsPerStep = 4
	}

	byName := make(map[string]Tool, len(tools))
	toolDefs := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		byName[t.Name] = t
		params := t.Parameters
		if params == nil {
			params = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		toolDefs = append(toolDefs, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        t.Name,
				"description": t.Description,
				"parameters":  params,
			},
		})
	}

	msgs := []chatMsg{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: userPrompt},
	}
	hc := r.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 25 * time.Second}
	}

	var out RunResult
	for step := 1; step <= maxSteps; step++ {
		if r.OnStep != nil {
			r.OnStep(ctx, step)
		}
		payload := map[string]any{
			"messages": msgs,
		}
		llm.ApplyChatCompletionParams(payload, r.BaseURL, r.Model, maxTokens, false)
		if len(toolDefs) > 0 && step < maxSteps {
			payload["tools"] = toolDefs
		}
		rawReq, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			strings.TrimRight(r.BaseURL, "/")+"/chat/completions", bytes.NewReader(rawReq))
		if err != nil {
			return out, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+r.APIKey)

		resp, err := hc.Do(req)
		if err != nil {
			return out, err
		}
		rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return out, &HTTPError{StatusCode: resp.StatusCode, Body: clip(string(rawResp), 240)}
		}

		var env struct {
			Choices []struct {
				Message chatMsg `json:"message"`
			} `json:"choices"`
			Usage Usage `json:"usage"`
		}
		if err := json.Unmarshal(rawResp, &env); err != nil || len(env.Choices) == 0 {
			return out, errors.New("agent: invalid response envelope")
		}
		out.Usage.PromptTokens += env.Usage.PromptTokens
		out.Usage.CompletionTokens += env.Usage.CompletionTokens
		out.Usage.TotalTokens += env.Usage.TotalTokens

		reply := env.Choices[0].Message
		msgs = append(msgs, reply)

		if len(reply.ToolCalls) == 0 {
			out.Content = stripFences(reply.Content)
			return out, nil
		}

		// Execute requested read-only tools up to per-step fan-out cap.
		for i, tc := range reply.ToolCalls {
			var outStr string
			if i >= maxToolsPerStep {
				outStr = `{"error":"per-step tool call cap exceeded"}`
			} else if tool, ok := byName[tc.Function.Name]; !ok {
				outStr = `{"error":"tool not permitted (read-only allowlist)"}`
			} else {
				args := json.RawMessage(tc.Function.Arguments)
				if len(bytes.TrimSpace(args)) == 0 {
					args = json.RawMessage(`{}`)
				}
				res, err := tool.Run(ctx, args)
				if err != nil {
					b, _ := json.Marshal(map[string]string{"error": err.Error()})
					outStr = string(b)
				} else {
					b, _ := json.Marshal(res)
					outStr = string(b)
				}
			}
			out.Trace = append(out.Trace, Step{
				Step:   step,
				Tool:   tc.Function.Name,
				Args:   clip(tc.Function.Arguments, 180),
				Result: clip(outStr, 300),
			})
			msgs = append(msgs, chatMsg{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    outStr,
			})
		}
	}
	return out, ErrMaxStepsExceeded
}

// runWithReasoner is the provider-neutral bounded loop: each step is one
// TurnReasoner call, followed by read-only tool execution.
func (r *Runner) runWithReasoner(ctx context.Context, systemPrompt, userPrompt string, tools []Tool) (RunResult, error) {
	maxSteps := r.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 5
	}
	maxToolsPerStep := r.MaxToolsPerStep
	if maxToolsPerStep <= 0 {
		maxToolsPerStep = 4
	}
	byName := make(map[string]Tool, len(tools))
	toolDefs := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		byName[t.Name] = t
		params := t.Parameters
		if params == nil {
			params = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		toolDefs = append(toolDefs, map[string]any{
			"type":     "function",
			"function": map[string]any{"name": t.Name, "description": t.Description, "parameters": params},
		})
	}

	msgs := []Message{{Role: "user", Content: userPrompt}}
	var out RunResult
	for step := 1; step <= maxSteps; step++ {
		if r.OnStep != nil {
			r.OnStep(ctx, step)
		}
		req := TurnRequest{
			SystemPrompt: systemPrompt,
			Goal:         userPrompt,
			Messages:     msgs,
			MaxTokens:    r.MaxTokens,
			TurnNo:       step,
		}
		if step < maxSteps {
			req.ToolDefs = toolDefs
		}
		resp, err := r.Reasoner.ReasonOneTurn(ctx, req)
		if err != nil {
			return out, err
		}
		out.Usage.PromptTokens += resp.Usage.PromptTokens
		out.Usage.CompletionTokens += resp.Usage.CompletionTokens
		out.Usage.TotalTokens += resp.Usage.TotalTokens
		msgs = append(msgs, Message{Role: "assistant", Content: resp.Content, ToolCalls: resp.ToolCalls})
		if len(resp.ToolCalls) == 0 {
			out.Content = resp.Content
			return out, nil
		}
		for i, tc := range resp.ToolCalls {
			var outStr string
			rawArgs := tc.RawArgs
			if rawArgs == "" {
				b, _ := json.Marshal(tc.Args)
				rawArgs = string(b)
			}
			if i >= maxToolsPerStep {
				outStr = `{"error":"per-step tool call cap exceeded"}`
			} else if tool, ok := byName[tc.Name]; !ok {
				outStr = `{"error":"tool not permitted (read-only allowlist)"}`
			} else {
				args := json.RawMessage(rawArgs)
				if len(bytes.TrimSpace(args)) == 0 {
					args = json.RawMessage(`{}`)
				}
				res, err := tool.Run(ctx, args)
				if err != nil {
					b, _ := json.Marshal(map[string]string{"error": err.Error()})
					outStr = string(b)
				} else {
					b, _ := json.Marshal(res)
					outStr = string(b)
				}
			}
			out.Trace = append(out.Trace, Step{Step: step, Tool: tc.Name, Args: clip(rawArgs, 180), Result: clip(outStr, 300)})
			msgs = append(msgs, Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: outStr})
		}
	}
	return out, ErrMaxStepsExceeded
}

func stripFences(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "```json")
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimSuffix(s, "```")
	return strings.TrimSpace(s)
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
