package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// AgentSession tracks one durable autonomous agent workflow mission/entity.
type AgentSession struct {
	WorkflowID       string    `json:"workflow_id"`
	TenantID         string    `json:"tenant_id"`
	AgentName        string    `json:"agent_name"`
	Goal             string    `json:"goal"`
	SenderRole       string    `json:"sender_role"`
	ThreadID         string    `json:"thread_id"`
	ParentWorkflowID string    `json:"parent_workflow_id"`
	DelegationDepth  int       `json:"delegation_depth"`
	TaintLevel       string    `json:"taint_level"`
	Status           string    `json:"status"`
	Turns            int       `json:"turns"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	TotalTokens      int       `json:"total_tokens"`
	WritesExecuted   int       `json:"writes_executed"`
	HITLApprovals    int       `json:"hitl_approvals"`
	RollingSummary   string    `json:"rolling_summary"`
	FinalSummary     string    `json:"final_summary"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// AgentTurn is one externalized turn stored in Postgres (keeps Temporal History <50KB).
type AgentTurn struct {
	ID            int64           `json:"id"`
	TenantID      string          `json:"tenant_id"`
	WorkflowID    string          `json:"workflow_id"`
	TurnNo        int             `json:"turn_no"`
	Role          string          `json:"role"` // user | assistant | tool | system
	Content       string          `json:"content"`
	ToolCallsJSON json.RawMessage `json:"tool_calls_json"`
	ToolCallID    string          `json:"tool_call_id"`
	ToolName      string          `json:"tool_name"`
	SummaryStub   string          `json:"summary_stub"`
	Tokens        int             `json:"tokens"`
	CreatedAt     time.Time       `json:"created_at"`
}

// ToolExecution is one durable idempotency & governance receipt for a tool call.
type ToolExecution struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	WorkflowID     string          `json:"workflow_id"`
	AgentName      string          `json:"agent_name"`
	TurnNo         int             `json:"turn_no"`
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	RiskTier       string          `json:"risk_tier"`
	IdempotencyKey string          `json:"idempotency_key"`
	ArgsHash       string          `json:"args_hash"`
	ArgsJSON       json.RawMessage `json:"args_json"`
	PolicyVerdict  string          `json:"policy_verdict"`
	Status         string          `json:"status"`
	ResultJSON     json.RawMessage `json:"result_json"`
	EscalationID   *string         `json:"escalation_id,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
}

// DailyUsage tracks per-tenant token and autonomous write spend budgets.
type DailyUsage struct {
	TenantID       string    `json:"tenant_id"`
	Day            time.Time `json:"day"`
	TokensUsed     int       `json:"tokens_used"`
	LLMCalls       int       `json:"llm_calls"`
	AutoWrites     int       `json:"auto_writes"`
	AutoSpendPaise int64     `json:"auto_spend_paise"`
}

// UpsertAgentSession creates or updates an autonomous agent session row.
func (s *Store) UpsertAgentSession(ctx context.Context, sess AgentSession) error {
	taint := sess.TaintLevel
	if taint != "UNTRUSTED_EXTERNAL" {
		taint = "TRUSTED"
	}
	status := sess.Status
	if status == "" {
		status = "RUNNING"
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO agent_sessions (
			workflow_id, tenant_id, agent_name, goal, sender_role, thread_id,
			parent_workflow_id, delegation_depth, taint_level, status,
			turns, prompt_tokens, completion_tokens, total_tokens,
			writes_executed, hitl_approvals, rolling_summary, final_summary
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
		ON CONFLICT (workflow_id) DO UPDATE SET
			status            = EXCLUDED.status,
			turns             = GREATEST(agent_sessions.turns, EXCLUDED.turns),
			prompt_tokens     = GREATEST(agent_sessions.prompt_tokens, EXCLUDED.prompt_tokens),
			completion_tokens = GREATEST(agent_sessions.completion_tokens, EXCLUDED.completion_tokens),
			total_tokens      = GREATEST(agent_sessions.total_tokens, EXCLUDED.total_tokens),
			writes_executed   = GREATEST(agent_sessions.writes_executed, EXCLUDED.writes_executed),
			hitl_approvals    = GREATEST(agent_sessions.hitl_approvals, EXCLUDED.hitl_approvals),
			rolling_summary   = CASE WHEN EXCLUDED.rolling_summary <> '' THEN EXCLUDED.rolling_summary ELSE agent_sessions.rolling_summary END,
			final_summary     = CASE WHEN EXCLUDED.final_summary <> '' THEN EXCLUDED.final_summary ELSE agent_sessions.final_summary END,
			updated_at        = now()`,
		sess.WorkflowID, sess.TenantID, sess.AgentName, sess.Goal, sess.SenderRole, sess.ThreadID,
		sess.ParentWorkflowID, sess.DelegationDepth, taint, status,
		sess.Turns, sess.PromptTokens, sess.CompletionTokens, sess.TotalTokens,
		sess.WritesExecuted, sess.HITLApprovals, sess.RollingSummary, sess.FinalSummary)
	if err != nil {
		return err
	}
	// The parent's session view lists its children, so it changed too.
	s.changed(ctx, sessionChange(sess.TenantID, sess.WorkflowID, sess.ParentWorkflowID))
	return nil
}

// GetAgentSession loads one session for a tenant.
func (s *Store) GetAgentSession(ctx context.Context, tenantID, workflowID string) (AgentSession, error) {
	var a AgentSession
	err := s.Pool.QueryRow(ctx, `
		SELECT workflow_id, tenant_id, agent_name, goal, sender_role, thread_id,
		       parent_workflow_id, delegation_depth, taint_level, status,
		       turns, prompt_tokens, completion_tokens, total_tokens,
		       writes_executed, hitl_approvals, rolling_summary, final_summary,
		       created_at, updated_at
		FROM agent_sessions WHERE tenant_id = $1 AND workflow_id = $2`, tenantID, workflowID).
		Scan(&a.WorkflowID, &a.TenantID, &a.AgentName, &a.Goal, &a.SenderRole, &a.ThreadID,
			&a.ParentWorkflowID, &a.DelegationDepth, &a.TaintLevel, &a.Status,
			&a.Turns, &a.PromptTokens, &a.CompletionTokens, &a.TotalTokens,
			&a.WritesExecuted, &a.HITLApprovals, &a.RollingSummary, &a.FinalSummary,
			&a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

// ListAgentSessions lists recent autonomous agent sessions for a factory.
func (s *Store) ListAgentSessions(ctx context.Context, tenantID string, limit int) ([]AgentSession, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT workflow_id, tenant_id, agent_name, goal, sender_role, thread_id,
		       parent_workflow_id, delegation_depth, taint_level, status,
		       turns, prompt_tokens, completion_tokens, total_tokens,
		       writes_executed, hitl_approvals, rolling_summary, final_summary,
		       created_at, updated_at
		FROM agent_sessions WHERE tenant_id = $1 ORDER BY updated_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[AgentSession])
}

// ListChildAgentSessions returns all sub-agent sessions spawned by parentWorkflowID.
func (s *Store) ListChildAgentSessions(ctx context.Context, tenantID, parentWorkflowID string) ([]AgentSession, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT workflow_id, tenant_id, agent_name, goal, sender_role, thread_id,
		       parent_workflow_id, delegation_depth, taint_level, status,
		       turns, prompt_tokens, completion_tokens, total_tokens,
		       writes_executed, hitl_approvals, rolling_summary, final_summary,
		       created_at, updated_at
		FROM agent_sessions
		WHERE tenant_id = $1 AND parent_workflow_id = $2
		ORDER BY created_at ASC`, tenantID, parentWorkflowID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[AgentSession])
}

// ListAgentTurnsRaw returns the full unmasked turn history for the Agent Harness UI inspector.
func (s *Store) ListAgentTurnsRaw(ctx context.Context, tenantID, workflowID string, limit int) ([]AgentTurn, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id, tenant_id, workflow_id, turn_no, role, content, tool_calls_json, tool_call_id, tool_name, summary_stub, tokens, created_at
		FROM agent_turns
		WHERE tenant_id = $1 AND workflow_id = $2
		ORDER BY id ASC LIMIT $3`, tenantID, workflowID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[AgentTurn])
}

// AppendAgentTurn stores one immutable turn externally in Postgres.
func (s *Store) AppendAgentTurn(ctx context.Context, t AgentTurn) error {
	tc := t.ToolCallsJSON
	if len(tc) == 0 {
		tc = json.RawMessage(`[]`)
	}
	stub := t.SummaryStub
	if stub == "" && t.Role == "tool" {
		stub = fmt.Sprintf("[tool %s executed at turn %d; %d bytes stored in tool_executions]", t.ToolName, t.TurnNo, len(t.Content))
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO agent_turns (tenant_id, workflow_id, turn_no, role, content, tool_calls_json, tool_call_id, tool_name, summary_stub, tokens)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		t.TenantID, t.WorkflowID, t.TurnNo, t.Role, t.Content, tc, t.ToolCallID, t.ToolName, stub, t.Tokens)
	if err != nil {
		return err
	}
	s.changed(ctx, sessionChange(t.TenantID, t.WorkflowID))
	return nil
}

// LoadAgentTurnsForContext loads recent turns and applies Anthropic/Manus
// observation masking: raw tool payloads older than the last keepFullTurns
// are replaced with their 1-line summary_stub to eliminate context rot.
func (s *Store) LoadAgentTurnsForContext(ctx context.Context, tenantID, workflowID string, maxTurns, keepFullTurns int) ([]AgentTurn, error) {
	if maxTurns <= 0 || maxTurns > 60 {
		maxTurns = 24
	}
	if keepFullTurns <= 0 {
		keepFullTurns = 4
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id, tenant_id, workflow_id, turn_no, role, content, tool_calls_json, tool_call_id, tool_name, summary_stub, tokens, created_at
		FROM (
			SELECT id, tenant_id, workflow_id, turn_no, role, content, tool_calls_json, tool_call_id, tool_name, summary_stub, tokens, created_at
			FROM agent_turns
			WHERE tenant_id = $1 AND workflow_id = $2
			ORDER BY id DESC LIMIT $3
		) sub ORDER BY id ASC`, tenantID, workflowID, maxTurns)
	if err != nil {
		return nil, err
	}
	turns, err := pgx.CollectRows(rows, pgx.RowToStructByPos[AgentTurn])
	if err != nil {
		return nil, err
	}
	if len(turns) == 0 {
		return turns, nil
	}
	maxTurnNo := turns[len(turns)-1].TurnNo
	cutoff := maxTurnNo - keepFullTurns
	for i := range turns {
		if turns[i].Role == "tool" && turns[i].TurnNo <= cutoff && turns[i].SummaryStub != "" {
			turns[i].Content = turns[i].SummaryStub
		}
	}
	return turns, nil
}

// ClaimToolExecution atomically reserves an idempotency slot before executing a
// tool. If this exact idempotency_key already completed, returns (existing, true, nil)
// so Temporal activity retries NEVER double-execute a write!
func (s *Store) ClaimToolExecution(ctx context.Context, in ToolExecution) (ToolExecution, bool, error) {
	args := in.ArgsJSON
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	res := in.ResultJSON
	if len(res) == 0 {
		res = json.RawMessage(`{}`)
	}
	status := in.Status
	if status == "" {
		status = "PENDING"
	}
	var out ToolExecution
	var inserted bool
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO tool_executions (
			tenant_id, workflow_id, agent_name, turn_no, tool_call_id, tool_name,
			risk_tier, idempotency_key, args_hash, args_json, policy_verdict, status, result_json, escalation_id
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NULLIF($14,'')::uuid)
		ON CONFLICT (tenant_id, idempotency_key) DO UPDATE SET tool_name = tool_executions.tool_name
		RETURNING id, tenant_id, workflow_id, agent_name, turn_no, tool_call_id, tool_name,
		          risk_tier, idempotency_key, args_hash, args_json, policy_verdict, status, result_json,
		          escalation_id, created_at, completed_at, (xmax = 0) AS inserted`,
		in.TenantID, in.WorkflowID, in.AgentName, in.TurnNo, in.ToolCallID, in.ToolName,
		in.RiskTier, in.IdempotencyKey, in.ArgsHash, args, in.PolicyVerdict, status, res, derefStr(in.EscalationID)).
		Scan(&out.ID, &out.TenantID, &out.WorkflowID, &out.AgentName, &out.TurnNo, &out.ToolCallID, &out.ToolName,
			&out.RiskTier, &out.IdempotencyKey, &out.ArgsHash, &out.ArgsJSON, &out.PolicyVerdict, &out.Status, &out.ResultJSON,
			&out.EscalationID, &out.CreatedAt, &out.CompletedAt, &inserted)
	if err != nil {
		return out, false, err
	}
	s.changed(ctx, sessionChange(in.TenantID, out.WorkflowID, in.WorkflowID))
	alreadyDone := !inserted && out.Status != "PENDING"
	return out, alreadyDone, nil
}

// CompleteToolExecution finalizes a claimed tool execution with its JSON receipt.
func (s *Store) CompleteToolExecution(ctx context.Context, tenantID, idempotencyKey, status string, result any, escalationID string) error {
	raw, _ := json.Marshal(orEmpty(result))
	// RETURNING workflow_id names the session view to refresh without changing
	// the signature. (tenant_id, idempotency_key) is unique: at most one row.
	var workflowID string
	err := s.Pool.QueryRow(ctx, `
		UPDATE tool_executions
		SET status = $3,
		    result_json = $4,
		    escalation_id = COALESCE(NULLIF($5,'')::uuid, escalation_id),
		    completed_at = now()
		WHERE tenant_id = $1 AND idempotency_key = $2
		RETURNING workflow_id`,
		tenantID, idempotencyKey, status, raw, escalationID).Scan(&workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // no such claim: nothing changed, as before (no error, no hint)
	}
	if err != nil {
		return err
	}
	s.changed(ctx, sessionChange(tenantID, workflowID))
	return nil
}

// ListToolExecutions returns recent tool execution receipts for audit & console.
func (s *Store) ListToolExecutions(ctx context.Context, tenantID, workflowID string, limit int) ([]ToolExecution, error) {
	if limit <= 0 || limit > 80 {
		limit = 40
	}
	var (
		rows pgx.Rows
		err  error
	)
	if workflowID != "" {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, tenant_id, workflow_id, agent_name, turn_no, tool_call_id, tool_name,
			       risk_tier, idempotency_key, args_hash, args_json, policy_verdict, status, result_json,
			       escalation_id, created_at, completed_at
			FROM tool_executions WHERE tenant_id = $1 AND workflow_id = $2
			ORDER BY turn_no ASC, created_at ASC LIMIT $3`, tenantID, workflowID, limit)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, tenant_id, workflow_id, agent_name, turn_no, tool_call_id, tool_name,
			       risk_tier, idempotency_key, args_hash, args_json, policy_verdict, status, result_json,
			       escalation_id, created_at, completed_at
			FROM tool_executions WHERE tenant_id = $1
			ORDER BY created_at DESC LIMIT $2`, tenantID, limit)
	}
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ToolExecution])
}

// GetDailyUsage returns today's token & autonomous write spend for a tenant.
func (s *Store) GetDailyUsage(ctx context.Context, tenantID string) (DailyUsage, error) {
	var u DailyUsage
	err := s.Pool.QueryRow(ctx, `
		SELECT tenant_id, day, tokens_used, llm_calls, auto_writes, auto_spend_paise
		FROM tenant_usage_daily WHERE tenant_id = $1 AND day = CURRENT_DATE`, tenantID).
		Scan(&u.TenantID, &u.Day, &u.TokensUsed, &u.LLMCalls, &u.AutoWrites, &u.AutoSpendPaise)
	if errors.Is(err, pgx.ErrNoRows) {
		return DailyUsage{TenantID: tenantID, Day: time.Now()}, nil
	}
	return u, err
}

// RecordDailyUsage atomically adds token/write/spend counters for today.
func (s *Store) RecordDailyUsage(ctx context.Context, tenantID string, addTokens, addLLMCalls, addAutoWrites int, addSpendPaise int64) (DailyUsage, error) {
	var u DailyUsage
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO tenant_usage_daily (tenant_id, day, tokens_used, llm_calls, auto_writes, auto_spend_paise)
		VALUES ($1, CURRENT_DATE, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, day) DO UPDATE SET
			tokens_used      = tenant_usage_daily.tokens_used + EXCLUDED.tokens_used,
			llm_calls        = tenant_usage_daily.llm_calls + EXCLUDED.llm_calls,
			auto_writes      = tenant_usage_daily.auto_writes + EXCLUDED.auto_writes,
			auto_spend_paise = tenant_usage_daily.auto_spend_paise + EXCLUDED.auto_spend_paise,
			updated_at       = now()
		RETURNING tenant_id, day, tokens_used, llm_calls, auto_writes, auto_spend_paise`,
		tenantID, addTokens, addLLMCalls, addAutoWrites, addSpendPaise).
		Scan(&u.TenantID, &u.Day, &u.TokensUsed, &u.LLMCalls, &u.AutoWrites, &u.AutoSpendPaise)
	if err == nil {
		// Every session view of the tenant shows today's usage.
		s.changed(ctx, changes.Change{Tenant: tenantID, AllSessions: true})
	}
	return u, err
}

func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
