package ledger

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// ListCandidates returns karigars who can do a role, with their live workload.
func (s *Store) ListCandidates(ctx context.Context, tenantID, role string) ([]domain.KarigarCandidate, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT k.id, k.name, k.phone, k.capacity_per_day, k.rework_count, k.completed_lots,
		       COUNT(l.id) FILTER (WHERE l.status IN ('ISSUED','LATE')) AS active
		FROM karigars k LEFT JOIN lots l ON l.karigar_id = k.id
		WHERE k.tenant_id = $1 AND k.role = $2
		GROUP BY k.id ORDER BY k.name`, tenantID, role)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (domain.KarigarCandidate, error) {
		var k domain.KarigarCandidate
		err := r.Scan(&k.ID, &k.Name, &k.Phone, &k.CapacityPerDay, &k.ReworkCount, &k.CompletedLots, &k.ActiveLots)
		return k, err
	})
}

// UpsertLots persists the People agent's plan. Idempotent on (order, stage, seq):
// if the activity retries, it gets back the same lot codes instead of new ones.
func (s *Store) UpsertLots(ctx context.Context, tenantID, orderID string, stage domain.StageSpec,
	plans []domain.LotPlan, slaDue time.Time, e Event) ([]domain.LotAssignment, error) {
	var out []domain.LotAssignment
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		out = out[:0]
		for _, p := range plans {
			a := domain.LotAssignment{Seq: p.Seq, KarigarID: p.KarigarID, KarigarName: p.Name,
				KarigarPhone: p.Phone, Units: p.Units, PiecesIn: p.PiecesIn}
			err := tx.QueryRow(ctx, `
				INSERT INTO lots (tenant_id, order_id, stage, seq, karigar_id, unit, pieces_in, sla_due_at, workflow_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, '')
				ON CONFLICT (tenant_id, order_id, stage, seq) DO UPDATE SET updated_at = lots.updated_at
				RETURNING id, lot_code, karigar_id, pieces_in, sla_due_at`,
				tenantID, orderID, stage.Name, p.Seq, p.KarigarID, string(stage.Unit), p.PiecesIn, slaDue).
				Scan(&a.LotID, &a.LotCode, &a.KarigarID, &a.PiecesIn, &a.SLADueAt)
			if err != nil {
				return err
			}
			a.WorkflowID = "lot:" + a.LotID
			if _, err := tx.Exec(ctx, `UPDATE lots SET workflow_id = $3 WHERE tenant_id = $1 AND id = $2`, tenantID, a.LotID, a.WorkflowID); err != nil {
				return err
			}
			out = append(out, a)
		}
		return recordEvent(ctx, tx, e)
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: tenantID})
	}
	return out, err
}

// Movement is one append-only row of the material ledger.
type Movement struct {
	TenantID       string
	OrderID        string
	LotID          string
	KarigarID      string
	Direction      string
	Unit           domain.Unit
	Quantity       float64
	ChallanNo      string
	Source         string
	Confidence     float64
	IdempotencyKey string
}

// RecordMovements appends material movements plus an audit event and optional
// outbound message in ONE transaction. Returns how many rows were new
// (0 means this exact challan was already recorded — a duplicate webhook).
func (s *Store) RecordMovements(ctx context.Context, ms []Movement, e *Event, msg *Message) (int, error) {
	inserted := 0
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		inserted = 0
		for _, m := range ms {
			if m.Quantity <= 0 {
				continue
			}
			tag, err := tx.Exec(ctx, `
				INSERT INTO material_movements (tenant_id, order_id, lot_id, karigar_id, direction, unit,
					quantity, challan_no, source, confidence, idempotency_key)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
				ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
				m.TenantID, m.OrderID, m.LotID, m.KarigarID, m.Direction, string(m.Unit),
				m.Quantity, m.ChallanNo, m.Source, m.Confidence, m.IdempotencyKey)
			if err != nil {
				return err
			}
			inserted += int(tag.RowsAffected())
		}
		if inserted == 0 {
			return nil
		}
		if e != nil {
			if err := recordEvent(ctx, tx, *e); err != nil {
				return err
			}
		}
		if msg != nil {
			return enqueueMessage(ctx, tx, *msg)
		}
		return nil
	})
	if err == nil {
		// One hint per tenant written (in practice every caller passes one tenant).
		for _, t := range movementTenants(ms, e, msg) {
			s.changed(ctx, changes.Change{Tenant: t})
		}
	}
	return inserted, err
}

// movementTenants lists the distinct tenants a RecordMovements call writes for.
func movementTenants(ms []Movement, e *Event, msg *Message) []string {
	var out []string
	add := func(t string) {
		t = changes.TenantKey(t)
		if t == "" {
			return
		}
		for _, x := range out {
			if x == t {
				return
			}
		}
		out = append(out, t)
	}
	for _, m := range ms {
		add(m.TenantID)
	}
	if e != nil {
		add(e.TenantID)
	}
	if msg != nil {
		add(msg.TenantID)
	}
	return out
}

// LotBalance sums the append-only ledger for one lot.
func (s *Store) LotBalance(ctx context.Context, tenantID, lotID string) (issued, returned, rejected float64, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT issued::float8, returned::float8, rejected::float8
		FROM lot_balances WHERE tenant_id = $1 AND lot_id = $2`, tenantID, lotID).
		Scan(&issued, &returned, &rejected)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return
}

// MarkLotLate bumps the chase counter and records the reminder sent.
func (s *Store) MarkLotLate(ctx context.Context, tenantID, lotID string, chaseNo int, e Event, msg Message) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE lots SET status = 'LATE', chase_count = GREATEST(chase_count, $3),
			updated_at = now() WHERE tenant_id = $1 AND id = $2`, tenantID, lotID, chaseNo); err != nil {
			return err
		}
		if err := recordEvent(ctx, tx, e); err != nil {
			return err
		}
		return enqueueMessage(ctx, tx, msg)
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}

// CloseLot finalises a lot, updates the karigar's track record and records any leak.
func (s *Store) CloseLot(ctx context.Context, tenantID, lotID, karigarID, status string, piecesOut int,
	rejectedLot bool, e Event, findings []Finding) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE lots SET status = $3, pieces_out = $4, updated_at = now()
			WHERE tenant_id = $1 AND id = $2 AND status IN ('ISSUED','LATE')`, tenantID, lotID, status, piecesOut)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 { // first close only: retries must not double-count the track record
			rework := 0
			if rejectedLot {
				rework = 1
			}
			if _, err := tx.Exec(ctx, `UPDATE karigars SET completed_lots = completed_lots + 1,
				rework_count = rework_count + $3 WHERE tenant_id = $1 AND id = $2`, tenantID, karigarID, rework); err != nil {
				return err
			}
		}
		for _, f := range findings {
			if err := recordFinding(ctx, tx, f); err != nil {
				return err
			}
		}
		return recordEvent(ctx, tx, e)
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}

// LotRef is what the inbox needs to route a message to the right Work-order agent.
type LotRef struct {
	LotID        string
	LotCode      string
	OrderID      string
	Stage        string
	KarigarID    string
	KarigarName  string
	KarigarPhone string
	Status       string
	WorkflowID   string
}

// CancelOpenLots closes all still-open (ISSUED/LATE) lots for a cancelled order
// so mid-production cancellation never leaves orphaned open lots in Postgres.
func (s *Store) CancelOpenLots(ctx context.Context, tenantID, orderID, reason string) (int, error) {
	var closed int
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE lots SET status = 'SHORT_CLOSED', pieces_out = COALESCE(pieces_out, 0), updated_at = now()
			WHERE tenant_id = $1 AND order_id = $2 AND status IN ('ISSUED', 'LATE')`, tenantID, orderID)
		if err != nil {
			return err
		}
		closed = int(tag.RowsAffected())
		if closed > 0 {
			if err := recordEvent(ctx, tx, Event{
				TenantID: tenantID, OrderID: orderID, Agent: domain.AgentWork, Kind: "lots_cancelled",
				Message:   "Closed open lots on order cancellation (" + reason + ").",
				DedupeKey: "lots-cancelled:" + orderID,
			}); err != nil {
				return err
			}
		}
		// Mark any still-running autonomous agent sessions bound to this order as CANCELLED.
		_, err = tx.Exec(ctx, `
			UPDATE agent_sessions
			SET status = 'CANCELLED', final_summary = $3, updated_at = now()
			WHERE tenant_id = $1 AND status IN ('RUNNING', 'WAITING_HITL')
			  AND (workflow_id LIKE '%:' || $2 || ':%'
			       OR thread_id = COALESCE((SELECT 'order:' || order_code FROM orders WHERE id = $2::uuid), ''))`,
			tenantID, orderID, "Order cancelled: "+reason)
		return err
	})
	if err == nil {
		// The cancelled agent sessions are matched by pattern and not returned,
		// so every session view of the tenant may have changed.
		s.changed(ctx, changes.Change{Tenant: tenantID, AllSessions: true})
	}
	return closed, err
}

// FindLot resolves a lot code like "M0051".
func (s *Store) FindLot(ctx context.Context, tenantID, code string) (LotRef, error) {
	var r LotRef
	err := s.Pool.QueryRow(ctx, `
		SELECT l.id, l.lot_code, l.order_id, l.stage, l.karigar_id, k.name, k.phone, l.status, l.workflow_id
		FROM lots l JOIN karigars k ON k.id = l.karigar_id
		WHERE l.tenant_id = $1 AND upper(l.lot_code) = upper($2)`, tenantID, code).
		Scan(&r.LotID, &r.LotCode, &r.OrderID, &r.Stage, &r.KarigarID, &r.KarigarName, &r.KarigarPhone, &r.Status, &r.WorkflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

// FindOpenLotByKarigar resolves "Rafiq ne 98 kurte diye" when no lot code was given:
// only succeeds if that karigar has exactly one open lot.
func (s *Store) FindOpenLotByKarigar(ctx context.Context, tenantID, name string) (LotRef, int, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT l.id, l.lot_code, l.order_id, l.stage, l.karigar_id, k.name, k.phone, l.status, l.workflow_id
		FROM lots l JOIN karigars k ON k.id = l.karigar_id
		WHERE l.tenant_id = $1 AND l.status IN ('ISSUED','LATE')
		  AND lower(k.name) LIKE lower($2) || '%'
		ORDER BY l.created_at`, tenantID, name)
	if err != nil {
		return LotRef{}, 0, err
	}
	refs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (LotRef, error) {
		var x LotRef
		err := r.Scan(&x.LotID, &x.LotCode, &x.OrderID, &x.Stage, &x.KarigarID, &x.KarigarName, &x.KarigarPhone, &x.Status, &x.WorkflowID)
		return x, err
	})
	if err != nil || len(refs) == 0 {
		return LotRef{}, 0, err
	}
	return refs[0], len(refs), nil
}
