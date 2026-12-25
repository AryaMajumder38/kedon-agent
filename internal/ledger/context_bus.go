package ledger

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// ContextEntry is one fact on the factory's Shared Context Blackboard. Any
// specialist agent can write here, and every other agent + the Company Manager
// reads from it so the fleet stays aligned without bloated chat prompts.
type ContextEntry struct {
	ID          string          `json:"id"`
	Scope       string          `json:"scope"` // company | order:K1001 | lot:M0051 | karigar:Imran | sku:cambric-ivory
	Key         string          `json:"key"`   // vendor_risk | low_stock | delay_alert | po_active | reassignment
	AuthorAgent string          `json:"author_agent"`
	Severity    string          `json:"severity"` // INFO | WARN | CRITICAL
	Summary     string          `json:"summary"`
	Data        json.RawMessage `json:"data"`
	Version     int             `json:"version"`
	TaintLevel  string          `json:"taint_level"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// UpsertContextInput publishes or updates a shared-context entry.
type UpsertContextInput struct {
	TenantID    string
	Scope       string
	Key         string
	AuthorAgent string
	Severity    string
	Summary     string
	Data        any
	TaintLevel  string
}

// PublishContext writes a structured fact onto the factory blackboard.
// Idempotent on (tenant_id, scope, key): increments version and refreshes timestamp.
func (s *Store) PublishContext(ctx context.Context, in UpsertContextInput) error {
	sev := in.Severity
	if sev != "INFO" && sev != "WARN" && sev != "CRITICAL" {
		sev = "INFO"
	}
	taint := in.TaintLevel
	if taint != "UNTRUSTED_EXTERNAL" {
		taint = "TRUSTED"
	}
	raw, _ := json.Marshal(orEmpty(in.Data))
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO shared_context (tenant_id, scope, key, author_agent, severity, summary, data, taint_level)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (tenant_id, scope, key) DO UPDATE
		SET author_agent = EXCLUDED.author_agent,
		    severity     = EXCLUDED.severity,
		    summary      = EXCLUDED.summary,
		    data         = EXCLUDED.data,
		    taint_level  = EXCLUDED.taint_level,
		    version      = shared_context.version + 1,
		    updated_at   = now()`,
		in.TenantID, in.Scope, in.Key, in.AuthorAgent, sev, in.Summary, raw, taint)
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: in.TenantID})
	return nil
}

// ReadSharedContext returns shared context matching optional scopes (or all
// recent company + entity facts when scopes is empty).
func (s *Store) ReadSharedContext(ctx context.Context, tenantID string, scopes []string, limit int) ([]ContextEntry, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	var (
		rows pgx.Rows
		err  error
	)
	if len(scopes) > 0 {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, scope, key, author_agent, severity, summary, data, version, taint_level, updated_at
			FROM shared_context
			WHERE tenant_id = $1 AND scope = ANY($2)
			ORDER BY updated_at DESC LIMIT $3`, tenantID, scopes, limit)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, scope, key, author_agent, severity, summary, data, version, taint_level, updated_at
			FROM shared_context
			WHERE tenant_id = $1
			ORDER BY updated_at DESC LIMIT $2`, tenantID, limit)
	}
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ContextEntry])
}

// AgentMessage is one immutable inter-agent communication row.
type AgentMessage struct {
	ID        int64           `json:"id"`
	ThreadID  string          `json:"thread_id"`
	FromAgent string          `json:"from_agent"`
	ToAgent   string          `json:"to_agent"`
	Topic     string          `json:"topic"`
	Body      string          `json:"body"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// NewAgentMessage records an inter-agent handoff, request, or broadcast.
type NewAgentMessage struct {
	TenantID  string
	ThreadID  string
	FromAgent string
	ToAgent   string
	Topic     string
	Body      string
	Payload   any
	DedupeKey string
}

// PostAgentMessage appends an inter-agent message (idempotent on dedupe_key).
func (s *Store) PostAgentMessage(ctx context.Context, m NewAgentMessage) error {
	raw, _ := json.Marshal(orEmpty(m.Payload))
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO agent_messages (tenant_id, thread_id, from_agent, to_agent, topic, body, payload, dedupe_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (tenant_id, dedupe_key) DO NOTHING`,
		m.TenantID, m.ThreadID, m.FromAgent, m.ToAgent, m.Topic, m.Body, raw, m.DedupeKey)
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: m.TenantID})
	return nil
}

// ListAgentMessages lists recent inter-agent messages (optionally filtered by thread).
func (s *Store) ListAgentMessages(ctx context.Context, tenantID, threadID string, limit int) ([]AgentMessage, error) {
	if limit <= 0 || limit > 60 {
		limit = 30
	}
	var (
		rows pgx.Rows
		err  error
	)
	if threadID != "" {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, thread_id, from_agent, to_agent, topic, body, payload, created_at
			FROM agent_messages WHERE tenant_id = $1 AND thread_id = $2
			ORDER BY id ASC LIMIT $3`, tenantID, threadID, limit)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, thread_id, from_agent, to_agent, topic, body, payload, created_at
			FROM agent_messages WHERE tenant_id = $1
			ORDER BY id DESC LIMIT $2`, tenantID, limit)
	}
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[AgentMessage])
}
