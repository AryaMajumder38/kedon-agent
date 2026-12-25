package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// PurchaseOrder is a fabric procurement order owned by the Purchase Agent.
type PurchaseOrder struct {
	ID             string     `json:"id"`
	POCode         string     `json:"po_code"`
	SKU            string     `json:"sku"`
	SupplierName   string     `json:"supplier_name"`
	Meters         float64    `json:"meters"`
	CostPaise      int64      `json:"cost_paise"`
	Status         string     `json:"status"`
	TriggeredBy    string     `json:"triggered_by"`
	WorkflowID     string     `json:"workflow_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	CreatedAt      time.Time  `json:"created_at"`
	ReceivedAt     *time.Time `json:"received_at,omitempty"`
}

// NewPurchaseOrder creates or resumes a PO idempotently.
type NewPurchaseOrder struct {
	TenantID       string
	SKU            string
	SupplierName   string
	Meters         float64
	CostPaise      int64
	NeedsApproval  bool
	TriggeredBy    string
	WorkflowID     string
	IdempotencyKey string
}

// CreatePurchaseOrder records a fabric PO idempotently.
func (s *Store) CreatePurchaseOrder(ctx context.Context, n NewPurchaseOrder) (PurchaseOrder, error) {
	status := "ORDERED"
	if n.NeedsApproval {
		status = "NEEDS_APPROVAL"
	}
	supplier := n.SupplierName
	if supplier == "" {
		supplier = "Surat Textile Mills"
	}
	id := uuid.NewString()
	var po PurchaseOrder
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO purchase_orders (id, tenant_id, sku, supplier_name, meters, cost_paise, status, triggered_by, workflow_id, idempotency_key)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (tenant_id, idempotency_key) DO UPDATE SET sku = purchase_orders.sku
		RETURNING id, po_code, sku, supplier_name, meters::float8, cost_paise, status, triggered_by, workflow_id, idempotency_key, created_at, received_at`,
		id, n.TenantID, n.SKU, supplier, n.Meters, n.CostPaise, status, n.TriggeredBy, n.WorkflowID, n.IdempotencyKey).
		Scan(&po.ID, &po.POCode, &po.SKU, &po.SupplierName, &po.Meters, &po.CostPaise, &po.Status, &po.TriggeredBy, &po.WorkflowID, &po.IdempotencyKey, &po.CreatedAt, &po.ReceivedAt)
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: n.TenantID})
	}
	return po, err
}

// UpdatePOStatus transitions a PO status (ORDERED / CANCELLED / RECEIVED).
func (s *Store) UpdatePOStatus(ctx context.Context, tenantID, poID, status string, e Event) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE purchase_orders
			SET status = $3,
			    received_at = CASE WHEN $3 = 'RECEIVED' THEN COALESCE(received_at, now()) ELSE received_at END
			WHERE tenant_id = $1 AND id = $2`, tenantID, poID, status); err != nil {
			return err
		}
		return recordEvent(ctx, tx, e)
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}

// ListPurchaseOrders returns recent POs for a factory.
func (s *Store) ListPurchaseOrders(ctx context.Context, tenantID string, limit int) ([]PurchaseOrder, error) {
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id, po_code, sku, supplier_name, meters::float8, cost_paise, status, triggered_by, workflow_id, idempotency_key, created_at, received_at
		FROM purchase_orders WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[PurchaseOrder])
}

// ReassignLot transfers an open lot to a different karigar and records audit + message.
func (s *Store) ReassignLot(ctx context.Context, tenantID, lotID, newKarigarID, newKarigarName, newKarigarPhone, reason, key string) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var orderID, lotCode, oldKarigar string
		err := tx.QueryRow(ctx, `SELECT l.order_id, l.lot_code, k.name FROM lots l JOIN karigars k ON k.id = l.karigar_id
			WHERE l.tenant_id = $1 AND l.id = $2`, tenantID, lotID).Scan(&orderID, &lotCode, &oldKarigar)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE lots SET karigar_id = $3, status = 'ISSUED', chase_count = 0, updated_at = now()
			WHERE tenant_id = $1 AND id = $2 AND status IN ('ISSUED','LATE')`, tenantID, lotID, newKarigarID); err != nil {
			return err
		}
		msg := fmt.Sprintf("Reassigned lot %s from %s → %s (%s).", lotCode, oldKarigar, newKarigarName, reason)
		if err := recordEvent(ctx, tx, Event{
			TenantID: tenantID, OrderID: orderID, Agent: domain.AgentPeople, Kind: "lot_reassigned",
			Message: msg, DedupeKey: "reassign:" + key,
		}); err != nil {
			return err
		}
		return enqueueMessage(ctx, tx, Message{
			TenantID: tenantID, OrderID: orderID, Name: newKarigarName, Phone: newKarigarPhone,
			Body:      fmt.Sprintf("%s ji, lot %s has been reassigned to you (%s). Please confirm receipt.", newKarigarName, lotCode, reason),
			DedupeKey: "reassign-msg:" + key,
		})
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}

// FindKarigarByName resolves a karigar by exact UUID or escaped name prefix
// (and returns role so callers verify role matches stage before reassigning).
func (s *Store) FindKarigarByName(ctx context.Context, tenantID, nameOrID string) (domain.KarigarCandidate, string, error) {
	var k domain.KarigarCandidate
	var role string
	raw := strings.TrimSpace(nameOrID)
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(raw)
	err := s.Pool.QueryRow(ctx, `
		SELECT k.id, k.name, k.phone, k.role, k.capacity_per_day, k.rework_count, k.completed_lots,
		       COUNT(l.id) FILTER (WHERE l.status IN ('ISSUED','LATE')) AS active
		FROM karigars k LEFT JOIN lots l ON l.karigar_id = k.id
		WHERE k.tenant_id = $1 AND (k.id::text = $2 OR lower(k.name) LIKE lower($3) || '%' ESCAPE '\')
		GROUP BY k.id ORDER BY k.name LIMIT 1`, tenantID, raw, escaped).
		Scan(&k.ID, &k.Name, &k.Phone, &role, &k.CapacityPerDay, &k.ReworkCount, &k.CompletedLots, &k.ActiveLots)
	if errors.Is(err, pgx.ErrNoRows) {
		return k, "", ErrNotFound
	}
	return k, role, err
}
