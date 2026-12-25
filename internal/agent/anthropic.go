package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/AryaMajumder38/sutr-os/internal/llm"
)

// minAnthropicMaxTokens leaves room for adaptive thinking (on by default on
// Claude Haiku 5.5 and counted toward max_tokens) plus the visible answer.
const minAnthropicMaxTokens = 8192

// AnthropicTurnReasoner executes one native Anthropic Messages API turn.
//
// Thinking blocks are intentionally NOT replayed across turns: sutr-os trims and
// masks older history before each turn, so the conversation is not append-only
// and replayed blocks would fail the model's history-editing check. The API
// accepts earlier assistant turns without their thinking blocks.
type AnthropicTurnReasoner struct {
	Client *anthropic.Client
	Model  string
	Effort anthropic.OutputConfigEffort
}

// ReasonOneTurn calls Claude for one think step and returns its tool calls.
func (r *AnthropicTurnReasoner) ReasonOneTurn(ctx context.Context, req TurnRequest) (TurnResponse, error) {
	if r == nil || r.Client == nil {
		return TurnResponse{}, errors.New("agent: anthropic client not configured")
	}
	model := r.Model
	if model == "" {
		model = llm.DefaultAnthropicModel
	}
	maxTokens := max(req.MaxTokens, minAnthropicMaxTokens)

	params := anthropic.MessageNewParams{
		Model:     model,
		MaxTokens: int64(maxTokens),
		Messages:  BuildAnthropicMessages(req.ContextPrompt, req.Goal, req.Messages),
		Tools:     AnthropicTools(req.ToolDefs),
		OutputConfig: anthropic.OutputConfigParam{
			Effort: r.Effort,
		},
	}
	if req.SystemPrompt != "" {
		// Static persona prompt + tools form a stable prefix: cache it.
		params.System = []anthropic.TextBlockParam{{
			Text:         req.SystemPrompt,
			CacheControl: anthropic.NewCacheControlEphemeralParam(),
		}}
	}

	resp, err := r.Client.Messages.New(ctx, params)
	if err != nil {
		return TurnResponse{}, fromAnthropicError(err)
	}
	if resp.StopReason == anthropic.StopReasonRefusal {
		return TurnResponse{}, &HTTPError{
			StatusCode: 422, // permanent: do not retry a refused prompt
			Body:       fmt.Sprintf("model refused (category=%q): %s", resp.StopDetails.Category, resp.StopDetails.Explanation),
		}
	}

	out := TurnResponse{Model: model, Source: "llm:" + model}
	in := int(resp.Usage.InputTokens + resp.Usage.CacheCreationInputTokens + resp.Usage.CacheReadInputTokens)
	out.Usage = Usage{PromptTokens: in, CompletionTokens: int(resp.Usage.OutputTokens), TotalTokens: in + int(resp.Usage.OutputTokens)}

	var text strings.Builder
	for i, block := range resp.Content {
		switch b := block.AsAny().(type) {
		case anthropic.TextBlock:
			if text.Len() > 0 {
				text.WriteString("\n")
			}
			text.WriteString(b.Text)
		case anthropic.ToolUseBlock:
			id := b.ID
			if id == "" {
				id = fmt.Sprintf("tc-%d-%d", req.TurnNo, i+1)
			}
			raw := string(b.Input)
			args := map[string]any{}
			if strings.TrimSpace(raw) != "" {
				_ = json.Unmarshal(b.Input, &args)
			}
			out.ToolCalls = append(out.ToolCalls, ToolCall{ID: id, Name: b.Name, Args: args, RawArgs: raw})
		}
	}
	out.Content = stripFences(text.String())
	if resp.StopReason == anthropic.StopReasonMaxTokens && len(out.ToolCalls) == 0 && out.Content == "" {
		return TurnResponse{}, errors.New("agent: response truncated at max_tokens before any output")
	}
	return out, nil
}

// AnthropicTools converts OpenAI-style {"type":"function","function":{...}} tool
// definitions into Anthropic custom tools.
func AnthropicTools(defs []map[string]any) []anthropic.ToolUnionParam {
	tools := make([]anthropic.ToolUnionParam, 0, len(defs))
	for _, def := range defs {
		fn, _ := def["function"].(map[string]any)
		if fn == nil {
			fn = def
		}
		name, _ := fn["name"].(string)
		if name == "" {
			continue
		}
		desc, _ := fn["description"].(string)
		params, _ := fn["parameters"].(map[string]any)
		tools = append(tools, anthropic.ToolUnionParam{OfTool: anthropicTool(name, desc, params)})
	}
	return tools
}

func anthropicTool(name, desc string, params map[string]any) *anthropic.ToolParam {
	schema := anthropic.ToolInputSchemaParam{Properties: map[string]any{}}
	extra := map[string]any{}
	for k, v := range params {
		switch k {
		case "type":
		case "properties":
			if v != nil {
				schema.Properties = v
			}
		case "required":
			switch req := v.(type) {
			case []string:
				schema.Required = req
			case []any:
				for _, s := range req {
					if str, ok := s.(string); ok {
						schema.Required = append(schema.Required, str)
					}
				}
			}
		default:
			extra[k] = v
		}
	}
	if len(extra) > 0 {
		schema.ExtraFields = extra
	}
	t := &anthropic.ToolParam{Name: name, InputSchema: schema}
	if desc != "" {
		t.Description = anthropic.String(desc)
	}
	return t
}

// BuildAnthropicMessages converts sutr-os's provider-neutral history into a
// valid Anthropic conversation: roles alternate, it starts and ends with a user
// turn (no prefill), every tool_result follows its tool_use, and tool_use
// blocks orphaned by history trimming get a placeholder result.
func BuildAnthropicMessages(contextPrompt, goal string, history []Message) []anthropic.MessageParam {
	type turn struct {
		role   string // "user" | "assistant"
		blocks []anthropic.ContentBlockParamUnion
	}
	var turns []turn
	push := func(role string, blocks ...anthropic.ContentBlockParamUnion) {
		if len(blocks) == 0 {
			return
		}
		if n := len(turns); n > 0 && turns[n-1].role == role {
			turns[n-1].blocks = append(turns[n-1].blocks, blocks...)
			return
		}
		turns = append(turns, turn{role: role, blocks: blocks})
	}

	if strings.TrimSpace(contextPrompt) != "" {
		push("user", anthropic.NewTextBlock(contextPrompt))
	}

	open := map[string]bool{} // tool_use ids awaiting a tool_result
	var pendingOrder []string
	closeOrphans := func() {
		var blocks []anthropic.ContentBlockParamUnion
		for _, id := range pendingOrder {
			if open[id] {
				blocks = append(blocks, anthropic.NewToolResultBlock(id, `{"error":"tool result unavailable (trimmed from context)"}`, true))
				delete(open, id)
			}
		}
		pendingOrder = nil
		push("user", blocks...)
	}

	for _, m := range history {
		switch m.Role {
		case "assistant":
			closeOrphans()
			var blocks []anthropic.ContentBlockParamUnion
			if strings.TrimSpace(m.Content) != "" {
				blocks = append(blocks, anthropic.NewTextBlock(m.Content))
			}
			for _, tc := range m.ToolCalls {
				if tc.ID == "" || tc.Name == "" {
					continue
				}
				var input any = tc.Args
				if tc.Args == nil {
					input = map[string]any{}
				}
				blocks = append(blocks, anthropic.NewToolUseBlock(tc.ID, input, tc.Name))
				open[tc.ID] = true
				pendingOrder = append(pendingOrder, tc.ID)
			}
			if len(turns) == 0 && len(blocks) > 0 {
				push("user", anthropic.NewTextBlock("Goal: "+goal))
			}
			push("assistant", blocks...)
		case "tool":
			if !open[m.ToolCallID] {
				continue // its tool_use was trimmed away; an unpaired result is invalid
			}
			delete(open, m.ToolCallID)
			content := m.Content
			if content == "" {
				content = "{}"
			}
			push("user", anthropic.NewToolResultBlock(m.ToolCallID, content, false))
		default: // user, system (harness notes) -> user text
			if strings.TrimSpace(m.Content) == "" {
				continue
			}
			// Text must come after every tool_result for the preceding tool_use.
			closeOrphans()
			text := m.Content
			if m.Role == "system" {
				text = "<system_note>\n" + text + "\n</system_note>"
			}
			push("user", anthropic.NewTextBlock(text))
		}
	}
	closeOrphans()

	if len(turns) == 0 || turns[len(turns)-1].role != "user" {
		g := goal
		if strings.TrimSpace(g) == "" {
			g = "Continue."
		}
		push("user", anthropic.NewTextBlock(g))
	}

	msgs := make([]anthropic.MessageParam, 0, len(turns))
	for _, t := range turns {
		if t.role == "assistant" {
			msgs = append(msgs, anthropic.NewAssistantMessage(t.blocks...))
		} else {
			msgs = append(msgs, anthropic.NewUserMessage(t.blocks...))
		}
	}
	return msgs
}

func fromAnthropicError(err error) error {
	var apiErr *anthropic.Error
	if errors.As(err, &apiErr) {
		he := &HTTPError{StatusCode: apiErr.StatusCode, Body: clip(apiErr.Error(), 240)}
		if apiErr.Response != nil {
			he.RetryAfter = parseRetryAfter(apiErr.Response.Header.Get("Retry-After"), "")
		}
		return he
	}
	return err
}
