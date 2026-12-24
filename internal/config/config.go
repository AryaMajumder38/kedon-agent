// Package config reads runtime settings from the environment.
package config

import (
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// Config is shared by the worker, API and simulator.
type Config struct {
	DatabaseURL           string
	TemporalAddress       string
	Namespace             string
	TaskQueue             string
	TaskQueueLLM          string
	HTTPAddr              string
	ChaosCrash            bool
	BootstrapSchedules    bool
	DemoSchedules         bool // fire demo-tenant proactive loops every 45-90s instead of their daily cron
	EncryptionKey         string
	WebhookSecret         string
	APIKey                string
	AuthTokens            string // optional: comma-separated token:tenantID:role entries (server-bound RBAC + tenant scoping)
	RequireAuth           bool   // fail closed when no APIKey/AuthTokens configured
	AllowUnsignedWebhooks bool   // opt-in override when API auth is enabled without WebhookSecret
	LLMBaseURL            string
	LLMAPIKey             string
	LLMModel              string
	LLMProvider           string // "anthropic" (native Messages API) or "openai" (OpenAI-compatible shim)
	LLMEffort             string // Anthropic output_config.effort: low|medium|high|xhigh|max ("" = model default)
	LLMRateLimit          float64
	WorkerMaxActivity     int
	WorkerMaxWorkflow     int
}

// Load reads env vars with local-dev defaults matching docker-compose.yml.
// Auto-detects SUTR_LLM_API_KEY, ANTHROPIC_API_KEY / CLAUDE_API_KEY, OPENAI_API_KEY,
// GEMINI_API_KEY, or GROQ_API_KEY so live probabilistic agents activate immediately
// with any standard provider key. Claude keys default to claude-haiku-5-5 on the
// native Anthropic Messages API.
func Load() Config {
	cpus := max(runtime.GOMAXPROCS(0), 2)
	llmKey, llmBase, llmModel := resolveLLMConfig()
	llmProvider := strings.ToLower(os.Getenv("SUTR_LLM_PROVIDER"))
	if llmProvider == "" {
		llmProvider = "openai"
		if strings.Contains(strings.ToLower(llmBase), "anthropic.com") || strings.HasPrefix(strings.ToLower(llmModel), "claude-") {
			llmProvider = "anthropic"
		}
	}
	return Config{
		DatabaseURL:     env("DATABASE_URL", "postgres://sutr:sutr@127.0.0.1:5433/sutr?sslmode=disable"),
		TemporalAddress: env("TEMPORAL_ADDRESS", "127.0.0.1:7233"),
		Namespace:       env("TEMPORAL_NAMESPACE", "default"),
		TaskQueue:       env("TEMPORAL_TASK_QUEUE", "sutr-fleet"),
		TaskQueueLLM:    env("TEMPORAL_LLM_TASK_QUEUE", "sutr-llm"),
		// Loopback by default: the API is unauthenticated unless SUTR_API_KEY /
		// SUTR_AUTH_TOKENS / SUTR_REQUIRE_AUTH is set. Containers set HTTP_ADDR=:8080
		// explicitly and publish the port on the host's loopback only.
		HTTPAddr:           env("HTTP_ADDR", "127.0.0.1:8080"),
		ChaosCrash:         truthy(os.Getenv("SUTR_CHAOS_CRASH_AFTER_TRANSFER")),
		BootstrapSchedules: envBool("SUTR_BOOTSTRAP_SCHEDULES", true),
		// Accelerated demo loops are free with the offline reasoner, but with a
		// live LLM key they exhaust the daily token budget within minutes, so
		// they are opt-in whenever a key is configured.
		DemoSchedules:         envBool("SUTR_DEMO_SCHEDULES", llmKey == ""),
		EncryptionKey:         os.Getenv("SUTR_ENCRYPTION_KEY"),
		WebhookSecret:         os.Getenv("SUTR_WEBHOOK_SECRET"),
		APIKey:                os.Getenv("SUTR_API_KEY"),
		AuthTokens:            os.Getenv("SUTR_AUTH_TOKENS"),
		RequireAuth:           truthy(os.Getenv("SUTR_REQUIRE_AUTH")),
		AllowUnsignedWebhooks: truthy(os.Getenv("SUTR_ALLOW_UNSIGNED_WEBHOOKS")),
		LLMBaseURL:            llmBase,
		LLMAPIKey:             llmKey,
		LLMModel:              llmModel,
		LLMProvider:           llmProvider,
		LLMEffort:             os.Getenv("SUTR_LLM_EFFORT"),
		LLMRateLimit:          envFloat("LLM_ACTIVITIES_PER_SECOND", 10),
		WorkerMaxActivity:     envInt("WORKER_MAX_CONCURRENT_ACTIVITIES", cpus*32),
		WorkerMaxWorkflow:     envInt("WORKER_MAX_CONCURRENT_WORKFLOWS", cpus*64),
	}
}

func resolveLLMConfig() (apiKey, baseURL, model string) {
	switch {
	case os.Getenv("SUTR_LLM_API_KEY") != "":
		return os.Getenv("SUTR_LLM_API_KEY"),
			env("SUTR_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("SUTR_LLM_MODEL", "gemini-2.5-flash")
	case os.Getenv("ANTHROPIC_API_KEY") != "" || os.Getenv("CLAUDE_API_KEY") != "":
		key := os.Getenv("ANTHROPIC_API_KEY")
		if key == "" {
			key = os.Getenv("CLAUDE_API_KEY")
		}
		return key,
			env("SUTR_LLM_BASE_URL", "https://api.anthropic.com"),
			env("SUTR_LLM_MODEL", "claude-haiku-5-5")
	case os.Getenv("OPENAI_API_KEY") != "":
		return os.Getenv("OPENAI_API_KEY"),
			env("SUTR_LLM_BASE_URL", "https://api.openai.com/v1"),
			env("SUTR_LLM_MODEL", "gpt-4o-mini")
	case os.Getenv("GEMINI_API_KEY") != "":
		return os.Getenv("GEMINI_API_KEY"),
			env("SUTR_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("SUTR_LLM_MODEL", "gemini-2.5-flash")
	case os.Getenv("GROQ_API_KEY") != "":
		return os.Getenv("GROQ_API_KEY"),
			env("SUTR_LLM_BASE_URL", "https://api.groq.com/openai/v1"),
			env("SUTR_LLM_MODEL", "llama-3.3-70b-versatile")
	default:
		return "",
			env("SUTR_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("SUTR_LLM_MODEL", "gemini-2.5-flash")
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			return f
		}
	}
	return def
}

func envBool(k string, def bool) bool {
	if v := os.Getenv(k); v != "" {
		return truthy(v)
	}
	return def
}

func truthy(v string) bool {
	switch strings.ToLower(v) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// IsLoopbackAddr reports whether a listen address only accepts local
// connections. ":8080" and "0.0.0.0:8080" bind every interface.
func IsLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// AuthEnabled reports whether any API authentication is configured.
func (c Config) AuthEnabled() bool {
	return c.RequireAuth || c.APIKey != "" || c.AuthTokens != ""
}
