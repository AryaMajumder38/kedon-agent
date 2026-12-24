package config

import "testing"

// clearLLMEnv blanks every variable resolveLLMConfig reads (t.Setenv restores them).
func clearLLMEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"SUTR_LLM_API_KEY", "SUTR_LLM_BASE_URL", "SUTR_LLM_MODEL", "SUTR_LLM_PROVIDER", "SUTR_LLM_EFFORT",
		"ANTHROPIC_API_KEY", "CLAUDE_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY", "GROQ_API_KEY",
		"SUTR_DEMO_SCHEDULES", "HTTP_ADDR",
	} {
		t.Setenv(k, "")
	}
}

func TestLoad_LLMProviderDetection(t *testing.T) {
	cases := []struct {
		name                  string
		env                   map[string]string
		provider, model, base string
		demoSchedules         bool
	}{
		{"offline", nil, "openai", "gemini-2.5-flash", "https://generativelanguage.googleapis.com/v1beta/openai", true},
		{"anthropic key defaults to haiku 5.5", map[string]string{"ANTHROPIC_API_KEY": "k"}, "anthropic", "claude-haiku-5-5", "https://api.anthropic.com", false},
		{"claude key alias", map[string]string{"CLAUDE_API_KEY": "k"}, "anthropic", "claude-haiku-5-5", "https://api.anthropic.com", false},
		{"anthropic key with model override", map[string]string{"ANTHROPIC_API_KEY": "k", "SUTR_LLM_MODEL": "claude-sonnet-5-5"}, "anthropic", "claude-sonnet-5-5", "https://api.anthropic.com", false},
		{"generic key + claude model routes native", map[string]string{"SUTR_LLM_API_KEY": "k", "SUTR_LLM_MODEL": "claude-haiku-5-5"}, "anthropic", "claude-haiku-5-5", "https://generativelanguage.googleapis.com/v1beta/openai", false},
		{"explicit provider override wins", map[string]string{"SUTR_LLM_API_KEY": "k", "SUTR_LLM_BASE_URL": "https://openrouter.ai/api/v1", "SUTR_LLM_MODEL": "claude-haiku-5-5", "SUTR_LLM_PROVIDER": "openai"}, "openai", "claude-haiku-5-5", "https://openrouter.ai/api/v1", false},
		{"openai key", map[string]string{"OPENAI_API_KEY": "k"}, "openai", "gpt-4o-mini", "https://api.openai.com/v1", false},
		{"demo schedules opt-in with key", map[string]string{"ANTHROPIC_API_KEY": "k", "SUTR_DEMO_SCHEDULES": "true"}, "anthropic", "claude-haiku-5-5", "https://api.anthropic.com", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearLLMEnv(t)
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			cfg := Load()
			if cfg.LLMProvider != c.provider || cfg.LLMModel != c.model || cfg.LLMBaseURL != c.base || cfg.DemoSchedules != c.demoSchedules {
				t.Fatalf("got provider=%q model=%q base=%q demo=%v", cfg.LLMProvider, cfg.LLMModel, cfg.LLMBaseURL, cfg.DemoSchedules)
			}
		})
	}
}

func TestLoad_DefaultsToLoopbackBind(t *testing.T) {
	clearLLMEnv(t)
	if got := Load().HTTPAddr; got != "127.0.0.1:8080" {
		t.Fatalf("default HTTP_ADDR must be loopback, got %q", got)
	}
}

func TestIsLoopbackAddr(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:8080": true,
		"localhost:8080": true,
		"[::1]:8080":     true,
		":8080":          false,
		"0.0.0.0:8080":   false,
		"192.168.1.5:80": false,
		"garbage":        false,
	} {
		if got := IsLoopbackAddr(addr); got != want {
			t.Errorf("IsLoopbackAddr(%q)=%v want %v", addr, got, want)
		}
	}
}
