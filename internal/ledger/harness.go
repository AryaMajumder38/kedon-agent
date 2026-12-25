package ledger

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// HarnessRun is one immutable telemetry record for an intent-scoped harness
// execution. Used for production evals, latency tracking, and security audits.
type HarnessRun struct {
	ID               int64     `json:"id"`
	TenantID         string    `json:"tenant_id,omitempty"`
	HarnessName      string    `json:"harness_name"`
	Intent           string    `json:"intent"`
	SenderRole       string    `json:"sender_role"`
	Prompt           string    `json:"prompt"`
	Answer           string    `json:"answer"`
	ToolsAllowed     []string  `json:"tools_allowed"`
	ToolsCalled      []string  `json:"tools_called"`
	BlockedTools     []string  `json:"blocked_tools"`
	Steps            int       `json:"steps"`
	LatencyMs        int       `json:"latency_ms"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	TotalTokens      int       `json:"total_tokens"`
	Source           string    `json:"source"`
	Verified         bool      `json:"verified"`
	CreatedAt        time.Time `json:"created_at"`
}

// RecordHarnessRun appends an immutable audit/eval row for a harness call.
func (s *Store) RecordHarnessRun(ctx context.Context, r HarnessRun) error {
	allowed, _ := json.Marshal(nonNil(r.ToolsAllowed))
	called, _ := json.Marshal(nonNil(r.ToolsCalled))
	blocked, _ := json.Marshal(nonNil(r.BlockedTools))
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO harness_runs (
			tenant_id, harness_name, intent, sender_role, prompt, answer,
			tools_allowed, tools_called, blocked_tools, steps, latency_ms,
			prompt_tokens, completion_tokens, total_tokens, source, verified
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
		r.TenantID, r.HarnessName, r.Intent, r.SenderRole, r.Prompt, r.Answer,
		allowed, called, blocked, r.Steps, r.LatencyMs,
		r.PromptTokens, r.CompletionTokens, r.TotalTokens, r.Source, r.Verified)
	if err != nil {
		return err
	}
	// No live view reads harness_runs; tenant-only hint for uniformity (see Store.changed).
	s.changed(ctx, changes.Change{Tenant: r.TenantID})
	return nil
}

// ListHarnessRuns returns recent harness executions for one factory.
func (s *Store) ListHarnessRuns(ctx context.Context, tenantID string, limit int) ([]HarnessRun, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id, harness_name, intent, sender_role, prompt, answer,
		       tools_allowed, tools_called, blocked_tools, steps, latency_ms,
		       prompt_tokens, completion_tokens, total_tokens, source, verified, created_at
		FROM harness_runs WHERE tenant_id = $1 ORDER BY id DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (HarnessRun, error) {
		var h HarnessRun
		var allowed, called, blocked []byte
		err := r.Scan(&h.ID, &h.HarnessName, &h.Intent, &h.SenderRole, &h.Prompt, &h.Answer,
			&allowed, &called, &blocked, &h.Steps, &h.LatencyMs,
			&h.PromptTokens, &h.CompletionTokens, &h.TotalTokens, &h.Source, &h.Verified, &h.CreatedAt)
		if err == nil {
			_ = json.Unmarshal(allowed, &h.ToolsAllowed)
			_ = json.Unmarshal(called, &h.ToolsCalled)
			_ = json.Unmarshal(blocked, &h.BlockedTools)
		}
		return h, err
	})
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
