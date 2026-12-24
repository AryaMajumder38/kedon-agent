package agent

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/llm"
)

// roles returns the role sequence and per-message block types of a converted conversation.
func convDump(t *testing.T, contextPrompt, goal string, hist []Message) []map[string]any {
	t.Helper()
	msgs := BuildAnthropicMessages(contextPrompt, goal, hist)
	b, err := json.Marshal(msgs)
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func assertValidConversation(t *testing.T, msgs []map[string]any) {
	t.Helper()
	if len(msgs) == 0 {
		t.Fatal("empty conversation")
	}
	if msgs[0]["role"] != "user" || msgs[len(msgs)-1]["role"] != "user" {
		t.Fatalf("conversation must start and end with user: %v", msgs)
	}
	open := map[string]bool{}
	for i, m := range msgs {
		if i > 0 && msgs[i-1]["role"] == m["role"] {
			t.Fatalf("roles must alternate at %d", i)
		}
		blocks, _ := m["content"].([]any)
		seenText := false
		for _, raw := range blocks {
			b := raw.(map[string]any)
			switch b["type"] {
			case "tool_use":
				open[b["id"].(string)] = true
			case "tool_result":
				id := b["tool_use_id"].(string)
				if !open[id] {
					t.Fatalf("tool_result %s without preceding tool_use", id)
				}
				if seenText {
					t.Fatalf("tool_result after text in message %d", i)
				}
				delete(open, id)
			case "text":
				seenText = true
			}
		}
		if m["role"] == "user" && len(open) > 0 {
			t.Fatalf("tool_use ids %v not answered in the next user message", open)
		}
	}
}

func TestBuildAnthropicMessages_FullLoop(t *testing.T) {
	hist := []Message{
		{Role: "user", Content: "Check stock"},
		{Role: "assistant", Content: "Looking", ToolCalls: []ToolCall{
			{ID: "a", Name: "get_fabric_stock", Args: map[string]any{}},
			{ID: "b", Name: "list_purchase_orders"},
		}},
		{Role: "tool", ToolCallID: "a", Content: `{"result":[]}`},
		{Role: "tool", ToolCallID: "b", Content: ""},
	}
	msgs := convDump(t, "<live_factory_snapshot/>", "Check stock", hist)
	assertValidConversation(t, msgs)
	if len(msgs) != 3 {
		t.Fatalf("want user(context+goal), assistant, user(results); got %d", len(msgs))
	}
}

func TestBuildAnthropicMessages_TrimmedHistory(t *testing.T) {
	// trimWorkingMessages can cut the assistant turn away, leaving orphan tool
	// results, and masking can drop results, leaving orphan tool_use blocks.
	hist := []Message{
		{Role: "tool", ToolCallID: "gone", Content: `{"masked":true}`},
		{Role: "assistant", ToolCalls: []ToolCall{{ID: "x", Name: "list_open_lots"}}},
		{Role: "system", Content: "Owner rejected: order 150m instead"},
		{Role: "tool", ToolCallID: "x", Content: `{"late":true}`}, // arrives after text: dropped, x was closed
		{Role: "assistant", ToolCalls: []ToolCall{{ID: "y", Name: "get_lot"}}},
	}
	msgs := convDump(t, "", "Fix late lots", hist)
	assertValidConversation(t, msgs)
}

func TestAnthropicTools_Conversion(t *testing.T) {
	defs := []map[string]any{{
		"type": "function",
		"function": map[string]any{
			"name":        "get_lot",
			"description": "Read one lot",
			"parameters": map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"lot_code": map[string]any{"type": "string"}},
				"required":             []any{"lot_code"},
				"additionalProperties": false,
			},
		},
	}, {"type": "function", "function": map[string]any{"name": ""}}}
	tools := AnthropicTools(defs)
	if len(tools) != 1 {
		t.Fatalf("want 1 tool, got %d", len(tools))
	}
	b, _ := json.Marshal(tools[0])
	s := string(b)
	for _, want := range []string{`"name":"get_lot"`, `"required":["lot_code"]`, `"additionalProperties":false`, `"type":"object"`} {
		if !strings.Contains(s, want) {
			t.Fatalf("tool JSON %s missing %s", s, want)
		}
	}
}

// ---- Live tests against the real Anthropic API (skipped without a key) ----

func liveReasoner(t *testing.T) *AnthropicTurnReasoner {
	t.Helper()
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Skip("ANTHROPIC_API_KEY not set")
	}
	c := llm.NewAnthropicClient(key, nil)
	return &AnthropicTurnReasoner{Client: &c, Model: llm.DefaultAnthropicModel}
}

var liveTools = []map[string]any{{
	"type": "function",
	"function": map[string]any{
		"name":        "get_fabric_stock",
		"description": "Return current warehouse fabric stock per SKU.",
		"parameters":  map[string]any{"type": "object", "properties": map[string]any{}},
	},
}, {
	"type": "function",
	"function": map[string]any{
		"name":        "get_lot",
		"description": "Read one production lot by code.",
		"parameters": map[string]any{
			"type":       "object",
			"properties": map[string]any{"lot_code": map[string]any{"type": "string"}},
			"required":   []string{"lot_code"},
		},
	},
}}

func TestLive_AnthropicReasoner_MultiTurnToolLoop(t *testing.T) {
	r := liveReasoner(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	sys := "You are a garment factory procurement agent. Always inspect stock with tools before answering. Ground every number in tool output."
	hist := []Message{{Role: "user", Content: "Is SKU COT-RED-60 below its reorder point? Check, then answer in one sentence."}}
	resp, err := r.ReasonOneTurn(ctx, TurnRequest{SystemPrompt: sys, Messages: hist, ToolDefs: liveTools, TurnNo: 1})
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if resp.Model != "claude-haiku-5-5" || resp.Usage.TotalTokens == 0 {
		t.Fatalf("unexpected model/usage: %+v", resp)
	}
	if len(resp.ToolCalls) == 0 || resp.ToolCalls[0].Name != "get_fabric_stock" {
		t.Fatalf("turn 1 should call get_fabric_stock, got %+v", resp)
	}
	t.Logf("turn1 tool calls=%d usage=%+v", len(resp.ToolCalls), resp.Usage)

	hist = append(hist, Message{Role: "assistant", Content: resp.Content, ToolCalls: resp.ToolCalls})
	for _, tc := range resp.ToolCalls {
		hist = append(hist, Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name,
			Content: `{"result":[{"sku":"COT-RED-60","available_meters":120,"reorder_point_meters":400,"low_stock":true}]}`})
	}
	resp2, err := r.ReasonOneTurn(ctx, TurnRequest{SystemPrompt: sys, Messages: hist, ToolDefs: liveTools, TurnNo: 2})
	if err != nil {
		t.Fatalf("turn 2 (thinking blocks not replayed): %v", err)
	}
	if len(resp2.ToolCalls) != 0 || !strings.Contains(resp2.Content, "120") {
		t.Fatalf("turn 2 should answer grounded in tool output (120m), got %+v", resp2)
	}
	t.Logf("turn2 answer=%q usage=%+v", resp2.Content, resp2.Usage)
}

func TestLive_AnthropicReasoner_TrimmedMaskedHistory(t *testing.T) {
	r := liveReasoner(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	hist := []Message{
		{Role: "tool", ToolCallID: "toolu_trimmed", ToolName: "get_lot", Content: `{"masked":"older observation"}`},
		{Role: "assistant", Content: "Checking lot.", ToolCalls: []ToolCall{{ID: "toolu_x1", Name: "get_lot", Args: map[string]any{"lot_code": "M0051"}}}},
		{Role: "system", Content: "Owner note: prioritise lot M0051."},
	}
	resp, err := r.ReasonOneTurn(ctx, TurnRequest{
		SystemPrompt: "You are a production ops agent.", ContextPrompt: "<live_factory_snapshot>{}</live_factory_snapshot>",
		Goal: "Recover late lot M0051", Messages: hist, ToolDefs: liveTools, TurnNo: 3,
	})
	if err != nil {
		t.Fatalf("trimmed/masked history should still be a valid request: %v", err)
	}
	t.Logf("tool calls=%d content=%q", len(resp.ToolCalls), clip(resp.Content, 120))
}

func TestLive_Runner_WithAnthropicReasoner(t *testing.T) {
	r := liveReasoner(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	calls := 0
	runner := &Runner{Reasoner: r, MaxSteps: 4, MaxTokens: 768}
	res, err := runner.RunWithUsage(ctx, "You answer questions about a garment factory. Use tools to look things up.",
		"How many good pieces came back for lot M0051? Use get_lot.",
		[]Tool{{
			Name: "get_lot", Description: "Read one production lot by code.",
			Parameters: map[string]any{"type": "object", "properties": map[string]any{"lot_code": map[string]any{"type": "string"}}, "required": []string{"lot_code"}},
			Run: func(_ context.Context, args json.RawMessage) (any, error) {
				calls++
				var a struct {
					LotCode string `json:"lot_code"`
				}
				_ = json.Unmarshal(args, &a)
				return map[string]any{"lot_code": a.LotCode, "issued_pieces": 500, "returned_good": 470, "rejected": 30}, nil
			},
		}})
	if err != nil {
		t.Fatalf("runner: %v", err)
	}
	if calls == 0 || !strings.Contains(res.Content, "470") {
		t.Fatalf("runner should call get_lot and report 470, calls=%d content=%q", calls, res.Content)
	}
	t.Logf("runner answer=%q trace=%d usage=%+v", clip(res.Content, 160), len(res.Trace), res.Usage)
}
