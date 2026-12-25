package config

import "testing"

// clearLLMEnv blanks every variable resolveLLMConfig reads (t.Setenv restores them).
func clearLLMEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"SUTR_LLM_API_KEY", "SUTR_LLM_BASE_URL", "SUTR_LLM_MODEL", "SUTR_LLM_PROVIDER", "SUTR_LLM_EFFORT",
		"ANTHROPIC_API_KEY", "CLAUDE_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY", "GROQ_API_KEY",
		"SUTR_DEMO_SCHEDULES", "HTTP_ADDR",
		"SUTR_SIDER_ADDR", "SUTR_SIDER_TOKEN", "SUTR_SIDER_TLS", "SUTR_SIDER_TIMEOUT_MS",
		"SUTR_RATE_LLM_PER_MIN", "SUTR_RATE_INBOX_PER_MIN",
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

func TestLoad_SiderDefaultsOff(t *testing.T) {
	clearLLMEnv(t)
	c := Load()
	if c.SiderEnabled() || c.SiderAddr != "" || c.SiderToken != "" || c.SiderTLS {
		t.Fatalf("sider must be off by default: %+v", c)
	}
	if c.SiderTimeoutMS != 250 {
		t.Fatalf("SiderTimeoutMS default = %d, want 250", c.SiderTimeoutMS)
	}
	if c.RateLLMPerMin != 0 || c.RateInboxPerMin != 0 {
		t.Fatalf("rate limits must be off by default: llm=%d inbox=%d", c.RateLLMPerMin, c.RateInboxPerMin)
	}
}

func TestLoad_SiderSettings(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{"addr and token", map[string]string{"SUTR_SIDER_ADDR": " sider:4000 ", "SUTR_SIDER_TOKEN": "t0k", "SUTR_SIDER_TLS": "yes"},
			Config{SiderAddr: "sider:4000", SiderToken: "t0k", SiderTLS: true, SiderTimeoutMS: 250}},
		{"custom timeout", map[string]string{"SUTR_SIDER_ADDR": "127.0.0.1:4000", "SUTR_SIDER_TIMEOUT_MS": "75"},
			Config{SiderAddr: "127.0.0.1:4000", SiderTimeoutMS: 75}},
		{"bad timeout keeps default", map[string]string{"SUTR_SIDER_ADDR": "127.0.0.1:4000", "SUTR_SIDER_TIMEOUT_MS": "-3"},
			Config{SiderAddr: "127.0.0.1:4000", SiderTimeoutMS: 250}},
		{"rate limits", map[string]string{"SUTR_RATE_LLM_PER_MIN": "30", "SUTR_RATE_INBOX_PER_MIN": "600"},
			Config{SiderTimeoutMS: 250, RateLLMPerMin: 30, RateInboxPerMin: 600}},
		{"rate limit garbage is off", map[string]string{"SUTR_RATE_LLM_PER_MIN": "lots"},
			Config{SiderTimeoutMS: 250}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearLLMEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			c := Load()
			got := Config{SiderAddr: c.SiderAddr, SiderToken: c.SiderToken, SiderTLS: c.SiderTLS,
				SiderTimeoutMS: c.SiderTimeoutMS, RateLLMPerMin: c.RateLLMPerMin, RateInboxPerMin: c.RateInboxPerMin}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			if c.SiderEnabled() != (tc.want.SiderAddr != "") {
				t.Fatalf("SiderEnabled() = %v", c.SiderEnabled())
			}
		})
	}
}
