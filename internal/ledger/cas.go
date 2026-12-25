package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// ErrVersionConflict is returned when an optimistic concurrency (CAS) write
// fails because another agent mutated the entity while this agent was thinking.
// FreshSnapshot carries the latest state so the LLM can replan cleanly.
type ErrVersionConflict struct {
	Entity          string         `json:"entity"`
	ID              string         `json:"id"`
	ExpectedVersion int            `json:"expected_version"`
	ActualVersion   int            `json:"actual_version"`
	FreshSnapshot   map[string]any `json:"fresh_snapshot"`
}

func (e *ErrVersionConflict) Error() string {
	return fmt.Sprintf("version conflict on %s %s: expected v%d, actual v%d", e.Entity, e.ID, e.ExpectedVersion, e.ActualVersion)
}

// LotSnapshot is a versioned view of one lot returned by read tools for CAS writes.
type LotSnapshot struct {
	LotID        string    `json:"lot_id"`
	LotCode      string    `json:"lot_code"`
	OrderID      string    `json:"order_id"`
	OrderCode    string    `json:"order_code"`
	Stage        string    `json:"stage"`
	KarigarID    string    `json:"karigar_id"`
	KarigarName  string    `json:"karigar_name"`
	KarigarRole  string    `json:"karigar_role"`
	KarigarPhone string    `json:"karigar_phone"`
	Unit         string    `json:"unit"`
	PiecesIn     int       `json:"pieces_in"`
	Issued       float64   `json:"issued"`
	Returned     float64   `json:"returned"`
	Rejected     float64   `json:"rejected"`
	Remaining    float64   `json:"remaining"`
	Status       string    `json:"status"`
	ChaseCount   int       `json:"chase_count"`
	SLADueAt     time.Time `json:"sla_due_at"`
	WorkflowID   string    `json:"workflow_id"`
	Version      int       `json:"version"`
}

// GetLotSnapshot fetches a single lot with live ledger balances and CAS version.
func (s *Store) GetLotSnapshot(ctx context.Context, tenantID, lotCode string) (LotSnapshot, error) {
	var ls LotSnapshot
	err := s.Pool.QueryRow(ctx, `
		SELECT l.id, l.lot_code, l.order_id, o.order_code, l.stage,
		       l.karigar_id, k.name, k.role, k.phone, l.unit, l.pieces_in,
		       COALESCE(b.issued, 0)::float8, COALESCE(b.returned, 0)::float8, COALESCE(b.rejected, 0)::float8,
		       l.status, l.chase_count, l.sla_due_at, l.workflow_id, l.version
		FROM lots l
		JOIN orders o ON o.id = l.order_id AND o.tenant_id = l.tenant_id
		JOIN karigars k ON k.id = l.karigar_id AND k.tenant_id = l.tenant_id
		LEFT JOIN lot_balances b ON b.lot_id = l.id AND b.tenant_id = l.tenant_id
		WHERE l.tenant_id = $1 AND upper(l.lot_code) = upper($2)`, tenantID, strings.TrimSpace(lotCode)).
		Scan(&ls.LotID, &ls.LotCode, &ls.OrderID, &ls.OrderCode, &ls.Stage,
			&ls.KarigarID, &ls.KarigarName, &ls.KarigarRole, &ls.KarigarPhone, &ls.Unit, &ls.PiecesIn,
			&ls.Issued, &ls.Returned, &ls.Rejected,
			&ls.Status, &ls.ChaseCount, &ls.SLADueAt, &ls.WorkflowID, &ls.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return ls, ErrNotFound
	}
	ls.Remaining = math.Max(0, ls.Issued-ls.Returned-ls.Rejected)
	return ls, err
}

// ListOpenLotsWithVersion lists open (ISSUED/LATE) lots with CAS version & balances.
func (s *Store) ListOpenLotsWithVersion(ctx context.Context, tenantID string, limit int) ([]LotSnapshot, error) {
	if limit <= 0 || limit > 50 {
		limit = 25
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT l.id, l.lot_code, l.order_id, o.order_code, l.stage,
		       l.karigar_id, k.name, k.role, k.phone, l.unit, l.pieces_in,
		       COALESCE(b.issued, 0)::float8, COALESCE(b.returned, 0)::float8, COALESCE(b.rejected, 0)::float8,
		       l.status, l.chase_count, l.sla_due_at, l.workflow_id, l.version
		FROM lots l
		JOIN orders o ON o.id = l.order_id AND o.tenant_id = l.tenant_id
		JOIN karigars k ON k.id = l.karigar_id AND k.tenant_id = l.tenant_id
		LEFT JOIN lot_balances b ON b.lot_id = l.id AND b.tenant_id = l.tenant_id
		WHERE l.tenant_id = $1 AND l.status IN ('ISSUED','LATE')
		ORDER BY l.sla_due_at ASC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (LotSnapshot, error) {
		var ls LotSnapshot
		err := r.Scan(&ls.LotID, &ls.LotCode, &ls.OrderID, &ls.OrderCode, &ls.Stage,
			&ls.KarigarID, &ls.KarigarName, &ls.KarigarRole, &ls.KarigarPhone, &ls.Unit, &ls.PiecesIn,
			&ls.Issued, &ls.Returned, &ls.Rejected,
			&ls.Status, &ls.ChaseCount, &ls.SLADueAt, &ls.WorkflowID, &ls.Version)
		ls.Remaining = math.Max(0, ls.Issued-ls.Returned-ls.Rejected)
		return ls, err
	})
	return out, err
}

// ReassignLotCAS atomically transfers an open lot to a new karigar ONLY if
// lots.version == expectedVersion. On mismatch, returns *ErrVersionConflict
// carrying the latest lot snapshot so the calling agent can replan.
func (s *Store) ReassignLotCAS(ctx context.Context, tenantID, lotCode string, expectedVersion int, newKarigarID, newKarigarName, newKarigarPhone, reason, key string) (LotSnapshot, error) {
	var updated LotSnapshot
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var cur LotSnapshot
		err := tx.QueryRow(ctx, `
			SELECT l.id, l.lot_code, l.order_id, o.order_code, l.stage,
			       l.karigar_id, k.name, k.role, k.phone, l.unit, l.pieces_in,
			       l.status, l.chase_count, l.sla_due_at, l.workflow_id, l.version
			FROM lots l
			JOIN orders o ON o.id = l.order_id AND o.tenant_id = l.tenant_id
			JOIN karigars k ON k.id = l.karigar_id AND k.tenant_id = l.tenant_id
			WHERE l.tenant_id = $1 AND upper(l.lot_code) = upper($2)
			FOR UPDATE OF l`, tenantID, strings.TrimSpace(lotCode)).
			Scan(&cur.LotID, &cur.LotCode, &cur.OrderID, &cur.OrderCode, &cur.Stage,
				&cur.KarigarID, &cur.KarigarName, &cur.KarigarRole, &cur.KarigarPhone, &cur.Unit, &cur.PiecesIn,
				&cur.Status, &cur.ChaseCount, &cur.SLADueAt, &cur.WorkflowID, &cur.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if cur.Status != domain.LotIssued && cur.Status != domain.LotLate {
			return fmt.Errorf("lot %s is %s (must be ISSUED or LATE to reassign)", cur.LotCode, cur.Status)
		}
		if expectedVersion > 0 && cur.Version != expectedVersion {
			return &ErrVersionConflict{
				Entity:          "lot",
				ID:              cur.LotCode,
				ExpectedVersion: expectedVersion,
				ActualVersion:   cur.Version,
				FreshSnapshot: map[string]any{
					"lot_code": cur.LotCode, "karigar": cur.KarigarName,
					"status": cur.Status, "version": cur.Version,
				},
			}
		}
		tag, err := tx.Exec(ctx, `
			UPDATE lots
			SET karigar_id = $3, status = 'ISSUED', chase_count = 0, version = version + 1, updated_at = now()
			WHERE tenant_id = $1 AND id = $2 AND version = $4`,
			tenantID, cur.LotID, newKarigarID, cur.Version)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return &ErrVersionConflict{Entity: "lot", ID: cur.LotCode, ExpectedVersion: expectedVersion, ActualVersion: cur.Version}
		}
		msg := fmt.Sprintf("Reassigned lot %s from %s → %s (%s).", cur.LotCode, cur.KarigarName, newKarigarName, reason)
		if err := recordEvent(ctx, tx, Event{
			TenantID: tenantID, OrderID: cur.OrderID, Agent: domain.AgentOps, Kind: "lot_reassigned",
			Message: msg, DedupeKey: "reassign-cas:" + key,
		}); err != nil {
			return err
		}
		if err := enqueueMessage(ctx, tx, Message{
			TenantID: tenantID, OrderID: cur.OrderID, Name: newKarigarName, Phone: newKarigarPhone,
			Body:      fmt.Sprintf("%s ji, lot %s has been reassigned to you (%s). Please confirm receipt.", newKarigarName, cur.LotCode, reason),
			DedupeKey: "reassign-cas-msg:" + key,
		}); err != nil {
			return err
		}
		updated = cur
		updated.KarigarID = newKarigarID
		updated.KarigarName = newKarigarName
		updated.KarigarPhone = newKarigarPhone
		updated.Status = domain.LotIssued
		updated.ChaseCount = 0
		updated.Version = cur.Version + 1
		return nil
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: tenantID})
	}
	return updated, err
}

// SplitLotResult is returned by SplitLotCAS when part of an open lot is shifted
// to a backup karigar (e.g., Imran's machine breaks: 40 stay with Imran, 60 move to Salma).
type SplitLotResult struct {
	OriginalLotCode    string               `json:"original_lot_code"`
	OriginalWorkflowID string               `json:"original_workflow_id"`
	OriginalNewVersion int                  `json:"original_new_version"`
	OriginalNewIssued  float64              `json:"original_new_issued"`
	OriginalPiecesIn   int                  `json:"original_pieces_in"`
	OriginalRemaining  float64              `json:"original_remaining"`
	NewLot             domain.LotAssignment `json:"new_lot"`
	Stage              string               `json:"stage"`
	OrderID            string               `json:"order_id"`
	OrderCode          string               `json:"order_code"`
}

// SplitLotCAS atomically carves moveUnits off an open lot into a brand-new sibling
// lot assigned to toKarigarID, enforcing optimistic concurrency (expectedVersion)
// and recording append-only audit + WhatsApp outbox notifications in 1 Tx.
func (s *Store) SplitLotCAS(ctx context.Context, tenantID, lotCode string, expectedVersion int, moveUnits float64,
	toKarigarID, toKarigarName, toKarigarPhone, reason, key string) (SplitLotResult, error) {
	var out SplitLotResult
	if moveUnits <= 0 {
		return out, errors.New("move_units must be positive")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var cur LotSnapshot
		err := tx.QueryRow(ctx, `
			SELECT l.id, l.lot_code, l.order_id, o.order_code, l.stage,
			       l.karigar_id, k.name, k.role, k.phone, l.unit, l.pieces_in,
			       l.status, l.chase_count, l.sla_due_at, l.workflow_id, l.version
			FROM lots l
			JOIN orders o ON o.id = l.order_id AND o.tenant_id = l.tenant_id
			JOIN karigars k ON k.id = l.karigar_id AND k.tenant_id = l.tenant_id
			WHERE l.tenant_id = $1 AND upper(l.lot_code) = upper($2)
			FOR UPDATE OF l`, tenantID, strings.TrimSpace(lotCode)).
			Scan(&cur.LotID, &cur.LotCode, &cur.OrderID, &cur.OrderCode, &cur.Stage,
				&cur.KarigarID, &cur.KarigarName, &cur.KarigarRole, &cur.KarigarPhone, &cur.Unit, &cur.PiecesIn,
				&cur.Status, &cur.ChaseCount, &cur.SLADueAt, &cur.WorkflowID, &cur.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if cur.Status != domain.LotIssued && cur.Status != domain.LotLate {
			return fmt.Errorf("lot %s is %s (cannot split closed lot)", cur.LotCode, cur.Status)
		}
		var issued, returned, rejected float64
		_ = tx.QueryRow(ctx, `SELECT COALESCE(issued,0)::float8, COALESCE(returned,0)::float8, COALESCE(rejected,0)::float8
			FROM lot_balances WHERE tenant_id = $1 AND lot_id = $2`, tenantID, cur.LotID).Scan(&issued, &returned, &rejected)
		if issued == 0 {
			issued = float64(cur.PiecesIn)
		}
		rem := math.Max(0, issued-returned-rejected)
		if expectedVersion > 0 && cur.Version != expectedVersion {
			return &ErrVersionConflict{
				Entity:          "lot",
				ID:              cur.LotCode,
				ExpectedVersion: expectedVersion,
				ActualVersion:   cur.Version,
				FreshSnapshot: map[string]any{
					"lot_code": cur.LotCode, "karigar": cur.KarigarName,
					"status": cur.Status, "remaining": rem, "version": cur.Version,
				},
			}
		}
		if moveUnits >= rem {
			return fmt.Errorf("move_units (%.2f) must be strictly less than remaining open units (%.2f); use reassign_lot_cas to move the entire lot", moveUnits, rem)
		}

		var nextSeq int
		if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(seq), 0) + 1 FROM lots WHERE tenant_id = $1 AND order_id = $2 AND stage = $3`,
			tenantID, cur.OrderID, cur.Stage).Scan(&nextSeq); err != nil {
			return err
		}

		movePieces := int(math.Round(moveUnits))
		if cur.Unit == string(domain.UnitMeters) && cur.PiecesIn > 0 && issued > 0 {
			movePieces = int(math.Round(float64(cur.PiecesIn) * (moveUnits / issued)))
		}
		if movePieces < 1 {
			movePieces = 1
		}
		keepPieces := max(1, cur.PiecesIn-movePieces)

		if _, err := tx.Exec(ctx, `UPDATE lots SET pieces_in = $3, version = version + 1, updated_at = now()
			WHERE tenant_id = $1 AND id = $2 AND version = $4`, tenantID, cur.LotID, keepPieces, cur.Version); err != nil {
			return err
		}

		// Ensure lot_code_seq is ahead of any manually imported/seeded lot codes.
		_, _ = tx.Exec(ctx, `SELECT setval('lot_code_seq', GREATEST(
			(SELECT last_value FROM lot_code_seq),
			COALESCE((SELECT MAX(substring(lot_code FROM 2)::bigint) FROM lots WHERE lot_code ~ '^M[0-9]+$'), 50)
		))`)

		var newLotID, newLotCode string
		if err := tx.QueryRow(ctx, `
			INSERT INTO lots (tenant_id, order_id, stage, seq, karigar_id, unit, pieces_in, sla_due_at, workflow_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, '')
			RETURNING id, lot_code`,
			tenantID, cur.OrderID, cur.Stage, nextSeq, toKarigarID, cur.Unit, movePieces, cur.SLADueAt).
			Scan(&newLotID, &newLotCode); err != nil {
			return err
		}
		wfID := "lot:" + newLotID
		if _, err := tx.Exec(ctx, `UPDATE lots SET workflow_id = $3 WHERE tenant_id = $1 AND id = $2`, tenantID, newLotID, wfID); err != nil {
			return err
		}

		// DDQ Finding #3: conserve ledger balance atomically!
		// 1. Append TRANSFER_OUT on the original lot so its issued balance drops by moveUnits.
		if _, err := tx.Exec(ctx, `
			INSERT INTO material_movements (tenant_id, order_id, lot_id, karigar_id, direction, unit, quantity, source, confidence, idempotency_key)
			VALUES ($1, $2, $3, $4, 'TRANSFER_OUT', $5, $6, 'agent_split', 1.0, $7)
			ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
			tenantID, cur.OrderID, cur.LotID, cur.KarigarID, cur.Unit, moveUnits, "split-out:"+key); err != nil {
			return err
		}
		// 2. Append ISSUE on the new lot using the SAME idempotency_key ("issue:"+newLotID)
		//    that IssueLot uses, so starting the child LotWorkflow NEVER double-issues!
		if _, err := tx.Exec(ctx, `
			INSERT INTO material_movements (tenant_id, order_id, lot_id, karigar_id, direction, unit, quantity, source, confidence, idempotency_key)
			VALUES ($1, $2, $3, $4, 'ISSUE', $5, $6, 'agent_split', 1.0, $7)
			ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
			tenantID, cur.OrderID, newLotID, toKarigarID, cur.Unit, moveUnits, "issue:"+newLotID); err != nil {
			return err
		}

		msg := fmt.Sprintf("Split lot %s: moved %.0f %s from %s → %s as new lot %s (%s).",
			cur.LotCode, moveUnits, cur.Unit, cur.KarigarName, toKarigarName, newLotCode, reason)
		if err := recordEvent(ctx, tx, Event{
			TenantID: tenantID, OrderID: cur.OrderID, Agent: domain.AgentOps, Kind: "lot_split",
			Message: msg, Data: map[string]any{"original_lot": cur.LotCode, "new_lot": newLotCode, "move_units": moveUnits, "to_karigar": toKarigarName},
			DedupeKey: "split:" + key,
		}); err != nil {
			return err
		}
		if err := enqueueMessage(ctx, tx, Message{
			TenantID: tenantID, OrderID: cur.OrderID, Name: toKarigarName, Phone: toKarigarPhone,
			Body:      fmt.Sprintf("%s ji, %s (%s) ke %.0f %s aapko shift kiye gaye hain (%s). Kripya pickup confirm karein.", toKarigarName, newLotCode, cur.Stage, moveUnits, cur.Unit, reason),
			DedupeKey: "split-to:" + key,
		}); err != nil {
			return err
		}
		if err := enqueueMessage(ctx, tx, Message{
			TenantID: tenantID, OrderID: cur.OrderID, Name: cur.KarigarName, Phone: cur.KarigarPhone,
			Body:      fmt.Sprintf("%s ji, theek hai — %s ke %.0f %s %s ko shift kar diye hain. Aap baaki %.0f %s time par bhej dena.", cur.KarigarName, cur.LotCode, moveUnits, cur.Unit, toKarigarName, rem-moveUnits, cur.Unit),
			DedupeKey: "split-from:" + key,
		}); err != nil {
			return err
		}

		out = SplitLotResult{
			OriginalLotCode:    cur.LotCode,
			OriginalWorkflowID: cur.WorkflowID,
			OriginalNewVersion: cur.Version + 1,
			OriginalNewIssued:  math.Max(0, issued-moveUnits),
			OriginalPiecesIn:   keepPieces,
			OriginalRemaining:  rem - moveUnits,
			Stage:              cur.Stage,
			OrderID:            cur.OrderID,
			OrderCode:          cur.OrderCode,
			NewLot: domain.LotAssignment{
				LotID:        newLotID,
				LotCode:      newLotCode,
				Seq:          nextSeq,
				KarigarID:    toKarigarID,
				KarigarName:  toKarigarName,
				KarigarPhone: toKarigarPhone,
				Units:        moveUnits,
				PiecesIn:     movePieces,
				SLADueAt:     cur.SLADueAt,
				WorkflowID:   wfID,
			},
		}
		return nil
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: tenantID})
	}
	return out, err
}

// PublishContextCAS writes a shared_context entry only if its current version
// matches expectedVersion (0 = must not exist yet; <0 = unconditional upsert).
func (s *Store) PublishContextCAS(ctx context.Context, in UpsertContextInput, expectedVersion int) (int, error) {
	sev := in.Severity
	if sev != "INFO" && sev != "WARN" && sev != "CRITICAL" {
		sev = "INFO"
	}
	raw, _ := json.Marshal(orEmpty(in.Data))

	taint := in.TaintLevel
	if taint != "UNTRUSTED_EXTERNAL" {
		taint = "TRUSTED"
	}
	if expectedVersion < 0 {
		// PublishContext publishes its own change hint.
		if err := s.PublishContext(ctx, in); err != nil {
			return 0, err
		}
		var v int
		_ = s.Pool.QueryRow(ctx, `SELECT version FROM shared_context WHERE tenant_id=$1 AND scope=$2 AND key=$3`,
			in.TenantID, in.Scope, in.Key).Scan(&v)
		return v, nil
	}

	var newVer int
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var curVer int
		var curSummary, curAuthor string
		err := tx.QueryRow(ctx, `SELECT version, summary, author_agent FROM shared_context
			WHERE tenant_id = $1 AND scope = $2 AND key = $3 FOR UPDATE`, in.TenantID, in.Scope, in.Key).
			Scan(&curVer, &curSummary, &curAuthor)
		if errors.Is(err, pgx.ErrNoRows) {
			if expectedVersion != 0 {
				return &ErrVersionConflict{
					Entity: "shared_context", ID: in.Scope + "/" + in.Key,
					ExpectedVersion: expectedVersion, ActualVersion: 0,
					FreshSnapshot: map[string]any{"exists": false},
				}
			}
			_, err = tx.Exec(ctx, `
				INSERT INTO shared_context (tenant_id, scope, key, author_agent, severity, summary, data, version, taint_level)
				VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8)`,
				in.TenantID, in.Scope, in.Key, in.AuthorAgent, sev, in.Summary, raw, taint)
			newVer = 1
			return err
		}
		if err != nil {
			return err
		}
		if curVer != expectedVersion {
			return &ErrVersionConflict{
				Entity: "shared_context", ID: in.Scope + "/" + in.Key,
				ExpectedVersion: expectedVersion, ActualVersion: curVer,
				FreshSnapshot: map[string]any{"summary": curSummary, "author": curAuthor, "version": curVer},
			}
		}
		_, err = tx.Exec(ctx, `
			UPDATE shared_context
			SET author_agent = $4, severity = $5, summary = $6, data = $7, taint_level = $9, version = version + 1, updated_at = now()
			WHERE tenant_id = $1 AND scope = $2 AND key = $3 AND version = $8`,
			in.TenantID, in.Scope, in.Key, in.AuthorAgent, sev, in.Summary, raw, expectedVersion, taint)
		newVer = curVer + 1
		return err
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: in.TenantID})
	}
	return newVer, err
}

// ResolveRecipientPhone checks that a WhatsApp recipient belongs to this tenant
// (a registered karigar, buyer, or factory owner) so agents cannot spam arbitrary numbers.
func (s *Store) ResolveRecipientPhone(ctx context.Context, tenantID, recipientName string) (name, phone, kind string, err error) {
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(strings.TrimSpace(recipientName))
	if escaped == "" {
		return "", "", "", ErrNotFound
	}
	err = s.Pool.QueryRow(ctx, `
		SELECT name, phone, 'karigar' FROM karigars
		WHERE tenant_id = $1 AND lower(name) LIKE lower($2) || '%' ESCAPE '\'
		LIMIT 1`, tenantID, escaped).Scan(&name, &phone, &kind)
	if err == nil {
		return name, phone, kind, nil
	}
	err = s.Pool.QueryRow(ctx, `
		SELECT buyer_name, buyer_phone, 'buyer' FROM orders
		WHERE tenant_id = $1 AND lower(buyer_name) LIKE lower($2) || '%' ESCAPE '\'
		ORDER BY created_at DESC LIMIT 1`, tenantID, escaped).Scan(&name, &phone, &kind)
	if err == nil {
		return name, phone, kind, nil
	}
	err = s.Pool.QueryRow(ctx, `
		SELECT owner_name, owner_phone, 'owner' FROM tenants
		WHERE id = $1 AND (lower(owner_name) LIKE lower($2) || '%' ESCAPE '\' OR lower($2) = 'owner')`,
		tenantID, escaped).Scan(&name, &phone, &kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", "", ErrNotFound
	}
	return name, phone, kind, err
}

// SendWhatsAppOutbox queues an idempotent WhatsApp message to a verified tenant contact.
func (s *Store) SendWhatsAppOutbox(ctx context.Context, tenantID, orderID, agentName, recipientName, phone, body, dedupeKey string) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := enqueueMessage(ctx, tx, Message{
			TenantID: tenantID, OrderID: orderID, Name: recipientName, Phone: phone,
			Body: body, DedupeKey: "wa:" + dedupeKey,
		}); err != nil {
			return err
		}
		return recordEvent(ctx, tx, Event{
			TenantID: tenantID, OrderID: orderID, Agent: agentName, Kind: "whatsapp_sent",
			Message:   fmt.Sprintf("WhatsApp → %s: %s", recipientName, body),
			DedupeKey: "wa-ev:" + dedupeKey,
		})
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}
