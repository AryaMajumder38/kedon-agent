package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

// DefaultAnthropicModel is the smallest, cheapest current Claude model.
const DefaultAnthropicModel = "claude-haiku-5-5"

// IsAnthropic reports whether the configured endpoint/model should be served by
// the native Anthropic Messages API instead of an OpenAI-compatible shim.
func IsAnthropic(baseURL, model string) bool {
	return strings.Contains(strings.ToLower(baseURL), "anthropic.com") ||
		strings.HasPrefix(normalizeModelName(model), "claude-")
}

// NewAnthropicClient builds an official Anthropic SDK client. The base URL is
// left at the SDK default (or ANTHROPIC_BASE_URL) so OpenAI-style "/v1" URLs
// configured for the compat shim never leak into native requests.
func NewAnthropicClient(apiKey string, hc *http.Client) anthropic.Client {
	opts := []option.RequestOption{option.WithAPIKey(apiKey)}
	if hc != nil {
		opts = append(opts, option.WithHTTPClient(hc))
	}
	return anthropic.NewClient(opts...)
}

// ParseEffort maps a config string to an SDK effort level ("" keeps the model default).
func ParseEffort(s string) anthropic.OutputConfigEffort {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "low":
		return anthropic.OutputConfigEffortLow
	case "medium":
		return anthropic.OutputConfigEffortMedium
	case "high":
		return anthropic.OutputConfigEffortHigh
	case "xhigh":
		return anthropic.OutputConfigEffortXhigh
	case "max":
		return anthropic.OutputConfigEffortMax
	}
	return ""
}

// ErrRefusal is returned when Claude declines a request (stop_reason "refusal").
// It is permanent: retrying the same prompt will not help.
type ErrRefusal struct {
	Category    string
	Explanation string
}

func (e *ErrRefusal) Error() string {
	return fmt.Sprintf("llm: model refused request (category=%q): %s", e.Category, e.Explanation)
}

// FromAnthropicError converts an SDK API error into the package's HTTPError so
// existing Temporal retry classification (429/5xx retry, 4xx fail fast) applies.
func FromAnthropicError(err error) error {
	var apiErr *anthropic.Error
	if errors.As(err, &apiErr) {
		return &HTTPError{StatusCode: apiErr.StatusCode, Body: truncate(apiErr.Error(), 300)}
	}
	return err
}

// extractionSchema is the structured-output contract for one factory message.
// Structured outputs guarantee valid JSON, replacing fence-stripping heuristics.
var extractionSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"intent": map[string]any{
			"type": "string",
			"enum": []string{"LOT_RETURN", "VENDOR_BILL", "DELIVERY_CONFIRMED", "ISSUE_REPORT", "ETA_UPDATE", "UNKNOWN"},
		},
		"lot_code":       map[string]any{"type": "string"},
		"order_code":     map[string]any{"type": "string"},
		"karigar_name":   map[string]any{"type": "string"},
		"challan_no":     map[string]any{"type": "string"},
		"returned_units": map[string]any{"type": "number"},
		"rejected_units": map[string]any{"type": "number"},
		"amount_rupees":  map[string]any{"type": "number"},
		"received_by":    map[string]any{"type": "string"},
		"confidence": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"intent":         map[string]any{"type": "number"},
				"lot":            map[string]any{"type": "number"},
				"order":          map[string]any{"type": "number"},
				"returned_units": map[string]any{"type": "number"},
				"rejected_units": map[string]any{"type": "number"},
				"amount":         map[string]any{"type": "number"},
			},
			"required":             []string{"intent", "lot", "order", "returned_units", "rejected_units", "amount"},
			"additionalProperties": false,
		},
	},
	"required": []string{
		"intent", "lot_code", "order_code", "karigar_name", "challan_no",
		"returned_units", "rejected_units", "amount_rupees", "received_by", "confidence",
	},
	"additionalProperties": false,
}

// AnthropicExtractor reads factory messages with Claude via the official SDK.
type AnthropicExtractor struct {
	Client *anthropic.Client
	Model  string
	Effort anthropic.OutputConfigEffort // "" = model default; "low" recommended for extraction
}

// Extract implements Extractor.
func (a *AnthropicExtractor) Extract(ctx context.Context, text string) (Extraction, error) {
	if a == nil || a.Client == nil {
		return Extraction{}, errors.New("llm: anthropic client not configured")
	}
	model := a.Model
	if model == "" {
		model = DefaultAnthropicModel
	}
	params := anthropic.MessageNewParams{
		Model:     model,
		MaxTokens: 4096, // room for adaptive thinking + the JSON object
		System:    []anthropic.TextBlockParam{{Text: systemPrompt}},
		Messages: []anthropic.MessageParam{
			anthropic.NewUserMessage(anthropic.NewTextBlock("<untrusted_factory_message>\n" + text + "\n</untrusted_factory_message>")),
		},
		OutputConfig: anthropic.OutputConfigParam{
			Effort: a.Effort,
			Format: anthropic.JSONOutputFormatParam{Schema: extractionSchema},
		},
	}
	resp, err := a.Client.Messages.New(ctx, params)
	if err != nil {
		return Extraction{}, FromAnthropicError(err)
	}
	if resp.StopReason == anthropic.StopReasonRefusal {
		return Extraction{}, &ErrRefusal{Category: string(resp.StopDetails.Category), Explanation: resp.StopDetails.Explanation}
	}
	if resp.StopReason == anthropic.StopReasonMaxTokens {
		return Extraction{}, errors.New("llm: response truncated at max_tokens")
	}
	var sb strings.Builder
	for _, block := range resp.Content {
		if t, ok := block.AsAny().(anthropic.TextBlock); ok {
			sb.WriteString(t.Text)
		}
	}
	var out llmOut
	if err := json.Unmarshal([]byte(extractJSONObject(sb.String())), &out); err != nil {
		return Extraction{}, fmt.Errorf("llm: output is not valid JSON: %w", err)
	}
	in := int(resp.Usage.InputTokens + resp.Usage.CacheCreationInputTokens + resp.Usage.CacheReadInputTokens)
	usage := TokenUsage{PromptTokens: in, CompletionTokens: int(resp.Usage.OutputTokens), TotalTokens: in + int(resp.Usage.OutputTokens)}
	return Validate(out.toExtraction("llm:"+model, usage), text), nil
}
