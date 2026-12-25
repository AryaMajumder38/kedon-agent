package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Escalation is a question parked in the owner's inbox. The workflow that asked
// it is blocked (durably, for days if needed) until the owner taps an option.
type Escalation struct {
	ID         string          `json:"id"`
	TenantID   string          `json:"tenant_id"`
	OrderID    string          `json:"order_id,omitempty"`
	OrderCode  string          `json:"order_code,omitempty"`
	WorkflowID string          `json:"workflow_id"`
	Agent      string          `json:"agent"`
	Kind       string          `json:"kind"`
	Question   string          `json:"question"`
	Options    []string        `json:"options"`
	Context    json.RawMessage `json:"context"`
	Status     string          `json:"status"`
	Decision   string          `json:"decision,omitempty"`
	Note       string          `json:"note,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
}

// NewEscalation is what an agent asks.
type NewEscalation struct {
	TenantID   string
	OrderID    string
	WorkflowID string
	Agent      string
	Kind       string
	Question   string
	Options    []string
	Context    any
	DedupeKey  string
}

// OpenEscalation creates (or, on retry, returns) an escalation and pings the owner.
func (s *Store) OpenEscalation(ctx context.Context, n NewEscalation, ownerMsg Message) (string, error) {
	var id string
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		opts, _ := json.Marshal(n.Options)
		c, _ := json.Marshal(orEmpty(n.Context))
		err := tx.QueryRow(ctx, `
			INSERT INTO escalations (tenant_id, order_id, workflow_id, agent, kind, question, options, context, dedupe_key)
			VALUES ($1, NULLIF($2,'')::uuid, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (tenant_id, dedupe_key) DO UPDATE SET dedupe_key = escalations.dedupe_key
			RETURNING id`,
			n.TenantID, n.OrderID, n.WorkflowID, n.Agent, n.Kind, n.Question, opts, c, n.DedupeKey).Scan(&id)
		if err != nil {
			return err
		}
		if err := recordEvent(ctx, tx, Event{TenantID: n.TenantID, OrderID: n.OrderID, Agent: n.Agent,
			Kind: "escalated", Message: "Asked owner: " + n.Question, DedupeKey: "esc:" + n.DedupeKey}); err != nil {
			return err
		}
		ownerMsg.DedupeKey = "esc-msg:" + n.DedupeKey
		return enqueueMessage(ctx, tx, ownerMsg)
	})
	if err == nil {
		s.changed(ctx, sessionChange(n.TenantID, n.WorkflowID))
	}
	return id, err
}

// GetEscalation loads one escalation.
func (s *Store) GetEscalation(ctx context.Context, tenantID, id string) (Escalation, error) {
	rows, err := s.Pool.Query(ctx, escSelect+` WHERE e.tenant_id = $1 AND e.id = $2`, tenantID, id)
	if err != nil {
		return Escalation{}, err
	}
	list, err := pgx.CollectRows(rows, scanEscalation)
	if err != nil {
		return Escalation{}, err
	}
	if len(list) == 0 {
		return Escalation{}, ErrNotFound
	}
	return list[0], nil
}

// ErrAlreadyResolved means the owner (or another device) already answered.
var ErrAlreadyResolved = errors.New("escalation already resolved")

// ResolveEscalation records the owner's tap. Exactly one answer wins.
func (s *Store) ResolveEscalation(ctx context.Context, tenantID, id, decision, note string) error {
	// RETURNING workflow_id names the session view to refresh without
	// changing the signature (the activity caller has no workflow id).
	var workflowID string
	err := s.Pool.QueryRow(ctx, `UPDATE escalations SET status = 'RESOLVED', decision = $3, note = $4, resolved_at = now()
		WHERE tenant_id = $1 AND id = $2 AND status = 'OPEN'
		RETURNING workflow_id`, tenantID, id, decision, note).Scan(&workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrAlreadyResolved
	}
	if err != nil {
		return err
	}
	c := sessionChange(tenantID, workflowID)
	c.AllSessions = len(c.Sessions) == 0
	s.changed(ctx, c)
	return nil
}

// ListEscalations returns open escalations (or all, newest first).
func (s *Store) ListEscalations(ctx context.Context, tenantID string, openOnly bool) ([]Escalation, error) {
	q := escSelect + ` WHERE e.tenant_id = $1`
	if openOnly {
		q += ` AND e.status = 'OPEN'`
	}
	rows, err := s.Pool.Query(ctx, q+` ORDER BY e.created_at DESC LIMIT 50`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanEscalation)
}

// ListEscalationsByWorkflow returns all HITL escalations (open and resolved)
// raised by a specific agent workflow execution.
func (s *Store) ListEscalationsByWorkflow(ctx context.Context, tenantID, workflowID string) ([]Escalation, error) {
	rows, err := s.Pool.Query(ctx, escSelect+` WHERE e.tenant_id = $1 AND e.workflow_id = $2 ORDER BY e.created_at ASC`, tenantID, workflowID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanEscalation)
}

const escSelect = `SELECT e.id, e.tenant_id, COALESCE(e.order_id::text,''), COALESCE(o.order_code,''), e.workflow_id,
	e.agent, e.kind, e.question, e.options, e.context, e.status, COALESCE(e.decision,''), COALESCE(e.note,''), e.created_at
	FROM escalations e LEFT JOIN orders o ON o.id = e.order_id`

func scanEscalation(r pgx.CollectableRow) (Escalation, error) {
	var e Escalation
	var opts []byte
	err := r.Scan(&e.ID, &e.TenantID, &e.OrderID, &e.OrderCode, &e.WorkflowID, &e.Agent, &e.Kind, &e.Question,
		&opts, &e.Context, &e.Status, &e.Decision, &e.Note, &e.CreatedAt)
	if err == nil {
		err = json.Unmarshal(opts, &e.Options)
	}
	return e, err
}
