package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUseMaxCompletionTokens(t *testing.T) {
	wantTrue := []string{"gpt-5", "gpt-5-mini", "gpt-5.2", "gpt-6", "openai/gpt-5", "o1", "o1-mini", "o3", "o3-mini", "o4-mini", "openai/o3-mini"}
	for _, m := range wantTrue {
		if !UseMaxCompletionTokens(m) {
			t.Errorf("UseMaxCompletionTokens(%q) = false, want true", m)
		}
	}
	wantFalse := []string{"gpt-4o", "gpt-4o-mini", "gpt-4.1", "gemini-2.5-flash", "gemini-3.1-flash-lite-preview", "claude-sonnet-4-5", "claude-haiku-4-5", "deepseek-chat", "llama-3.3-70b-versatile"}
	for _, m := range wantFalse {
		if UseMaxCompletionTokens(m) {
			t.Errorf("UseMaxCompletionTokens(%q) = true, want false", m)
		}
	}
}

func TestOpenAICompatible_ProviderPayloadsAndJSONExtraction(t *testing.T) {
	t.Run("GPT-5 uses max_completion_tokens without temperature", func(t *testing.T) {
		var got map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&got)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"content": `{"intent":"LOT_RETURN","lot_code":"M0052","returned_units":110,"confidence":{"intent":0.95,"lot":0.99,"returned_units":0.98}}`,
					},
				}},
			})
		}))
		defer srv.Close()

		ex, err := (&OpenAICompatible{BaseURL: srv.URL, APIKey: "k", Model: "gpt-5-mini"}).Extract(context.Background(), "Rafiq ne M0052 ke 110 kurte wapas diye")
		if err != nil {
			t.Fatalf("Extract failed: %v", err)
		}
		if ex.ReturnedUnits != 110 || ex.Overall < 0.9 {
			t.Fatalf("unexpected extraction: %+v", ex)
		}
		if _, ok := got["max_completion_tokens"]; !ok {
			t.Fatalf("expected max_completion_tokens for gpt-5-mini, got %+v", got)
		}
		if _, hasOld := got["max_tokens"]; hasOld {
			t.Fatalf("must not send max_tokens for gpt-5-mini, got %+v", got)
		}
		if _, hasTemp := got["temperature"]; hasTemp {
			t.Fatalf("must not send temperature for gpt-5-mini, got %+v", got)
		}
	})

	t.Run("Claude omits response_format and extracts prose-wrapped JSON", func(t *testing.T) {
		var got map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&got)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"content": "Here is the extracted JSON:\n```json\n{\"intent\":\"LOT_RETURN\",\"lot_code\":\"M0052\",\"returned_units\":110,\"confidence\":{\"intent\":0.96,\"lot\":0.99,\"returned_units\":0.97}}\n```",
					},
				}},
			})
		}))
		defer srv.Close()

		ex, err := (&OpenAICompatible{BaseURL: srv.URL, APIKey: "k", Model: "claude-sonnet-4-5"}).Extract(context.Background(), "Rafiq ne M0052 ke 110 kurte wapas diye")
		if err != nil {
			t.Fatalf("Extract failed: %v", err)
		}
		if ex.ReturnedUnits != 110 || ex.Overall < 0.9 {
			t.Fatalf("unexpected extraction: %+v", ex)
		}
		if _, hasRF := got["response_format"]; hasRF {
			t.Fatalf("must omit response_format for Claude models, got %+v", got)
		}
		if _, hasMax := got["max_tokens"]; !hasMax {
			t.Fatalf("expected max_tokens for Claude, got %+v", got)
		}
		if _, hasTemp := got["temperature"]; hasTemp {
			t.Fatalf("must not send temperature for Claude (current models 400 on it), got %+v", got)
		}
	})

	t.Run("non-Claude chat models keep temperature 0", func(t *testing.T) {
		payload := map[string]any{}
		ApplyChatCompletionParams(payload, "https://api.openai.com/v1", "gpt-4o-mini", 512, true)
		if payload["temperature"] != 0 {
			t.Fatalf("expected temperature 0 for gpt-4o-mini, got %+v", payload)
		}
	})
}
