package llm

import (
	"strconv"
	"strings"
)

// normalizeModelName strips any router/provider prefix (e.g. "openai/gpt-5-mini" -> "gpt-5-mini")
// and lowercases the model name for provider-capability checks.
func normalizeModelName(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndex(m, "/"); idx >= 0 {
		m = m[idx+1:]
	}
	return m
}

// UseMaxCompletionTokens reports whether the target OpenAI model uses
// `max_completion_tokens` and disallows custom `temperature: 0`
// (OpenAI o1/o3/o4 reasoning models and GPT-5+ models).
func UseMaxCompletionTokens(model string) bool {
	m := normalizeModelName(model)
	if m == "" {
		return false
	}
	// OpenAI o-series reasoning models: o1, o1-mini, o3, o3-mini, o4-mini, ...
	if len(m) >= 2 && m[0] == 'o' && m[1] >= '1' && m[1] <= '9' {
		if len(m) == 2 || m[2] == '-' || m[2] == '.' || m[2] == '_' {
			return true
		}
	}
	// OpenAI GPT-5+ series: gpt-5, gpt-5-mini, gpt-5.1, gpt-6, ...
	if strings.HasPrefix(m, "gpt-") {
		rest := m[len("gpt-"):]
		end := 0
		for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
			end++
		}
		if end > 0 {
			if major, err := strconv.Atoi(rest[:end]); err == nil && major >= 5 {
				return true
			}
		}
	}
	return false
}

// SupportsJSONObjectFormat reports whether the endpoint/model reliably accepts
// `response_format: {"type":"json_object"}`. Anthropic's OpenAI-compatible
// endpoint ignores or rejects json_object, so we omit it for Claude models and
// rely on strict JSON parsing + fence/object extraction.
func SupportsJSONObjectFormat(baseURL, model string) bool {
	if strings.Contains(strings.ToLower(baseURL), "anthropic.com") {
		return false
	}
	m := normalizeModelName(model)
	if strings.HasPrefix(m, "claude-") {
		return false
	}
	return true
}

// ApplyChatCompletionParams populates model, token-limit, temperature, and
// optional JSON response_format fields in a provider-compatible way across
// Gemini, OpenAI (GPT-4o / GPT-4.1 / GPT-5+ / o1 / o3 / o4), Anthropic Claude,
// DeepSeek, OpenRouter, Groq, and local OpenAI-compatible gateways.
func ApplyChatCompletionParams(payload map[string]any, baseURL, model string, maxTokens int, wantJSONObject bool) {
	payload["model"] = model
	if UseMaxCompletionTokens(model) {
		payload["max_completion_tokens"] = maxTokens
	} else {
		payload["max_tokens"] = maxTokens
		// Current Claude models (Haiku/Sonnet/Opus 5.5) reject any non-default
		// sampling parameter with a 400, so leave temperature unset for them.
		if !strings.HasPrefix(normalizeModelName(model), "claude-") {
			payload["temperature"] = 0
		}
	}
	if wantJSONObject && SupportsJSONObjectFormat(baseURL, model) {
		payload["response_format"] = map[string]string{"type": "json_object"}
	}
}

// extractJSONObject strips markdown code fences and extracts the outermost JSON
// object when a model (e.g. Claude without response_format) wraps JSON in prose.
func extractJSONObject(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			s = s[nl+1:]
		} else {
			s = strings.TrimPrefix(strings.TrimPrefix(s, "```json"), "```")
		}
		s = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), "```"))
	}
	if strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") {
		return s
	}
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return s
}
