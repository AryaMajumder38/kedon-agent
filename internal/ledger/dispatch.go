package ledger

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// Shipment is a dispatched consignment.
type Shipment struct {
	Carrier     string `json:"carrier"`
	TrackingRef string `json:"tracking_ref"`
	Pieces      int    `json:"pieces"`
}

// BookShipment records dispatch (idempotent per order) and notifies the buyer.
func (s *Store) BookShipment(ctx context.Context, tenantID, orderID string, sh Shipment, e Event, msg Message) (Shipment, error) {
	var out Shipment
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO deliveries (tenant_id, order_id, pieces, carrier, tracking_ref, status)
			VALUES ($1, $2, $3, $4, $5, 'IN_TRANSIT')
			ON CONFLICT (tenant_id, order_id) DO UPDATE SET carrier = deliveries.carrier
			RETURNING carrier, tracking_ref, pieces`,
			tenantID, orderID, sh.Pieces, sh.Carrier, sh.TrackingRef).Scan(&out.Carrier, &out.TrackingRef, &out.Pieces)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET status = 'DISPATCHED', current_stage = 'dispatch', updated_at = now()
			WHERE tenant_id = $1 AND id = $2`, tenantID, orderID); err != nil {
			return err
		}
		if err := recordEvent(ctx, tx, e); err != nil {
			return err
		}
		return enqueueMessage(ctx, tx, msg)
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: tenantID})
	}
	return out, err
}

// ConfirmDelivery marks goods received and raises the buyer invoice in one transaction.
func (s *Store) ConfirmDelivery(ctx context.Context, tenantID, orderID, receivedBy, proof string,
	invoiceNo string, pieces int, amountPaise int64, e Event, msg Message) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET status = 'DELIVERED', received_by = $3, proof_of_delivery = $4,
			delivered_at = COALESCE(delivered_at, now()) WHERE tenant_id = $1 AND order_id = $2`,
			tenantID, orderID, receivedBy, proof); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO invoices (tenant_id, order_id, invoice_no, pieces, amount_paise)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, order_id) DO NOTHING`,
			tenantID, orderID, invoiceNo, pieces, amountPaise); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET status = 'DELIVERED', current_stage = 'closed', updated_at = now()
			WHERE tenant_id = $1 AND id = $2`, tenantID, orderID); err != nil {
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

// PnL is the Accounts agent's closing statement for an order, computed from the ledger.
type PnL struct {
	InvoicedPaise   int64 `json:"invoiced_paise"`
	FabricCostPaise int64 `json:"fabric_cost_paise"`
	JobWorkPaise    int64 `json:"job_work_paise"`
	ProfitPaise     int64 `json:"profit_paise"`
	LeaksFoundPaise int64 `json:"leaks_found_paise"`
	PaymentsMade    int   `json:"payments_made"`
	BankTransfers   int   `json:"bank_transfers"`
}

// OrderPnL computes the closing statement. Fabric cost is passed in from policy.
func (s *Store) OrderPnL(ctx context.Context, tenantID, orderID string, fabricCostPaise int64) (PnL, error) {
	p := PnL{FabricCostPaise: fabricCostPaise}
	err := s.Pool.QueryRow(ctx, `
		SELECT
		  COALESCE((SELECT amount_paise FROM invoices WHERE tenant_id = $1 AND order_id = $2), 0),
		  COALESCE((SELECT SUM(amount_paise) FROM payments WHERE tenant_id = $1 AND order_id = $2 AND status = 'PAID'), 0),
		  (SELECT COUNT(*) FROM payments WHERE tenant_id = $1 AND order_id = $2 AND status = 'PAID'),
		  COALESCE((SELECT SUM(amount_paise) FROM leak_findings WHERE tenant_id = $1 AND order_id = $2), 0),
		  (SELECT COUNT(*) FROM mockbank.transfers t JOIN payments p ON p.idempotency_key = t.idempotency_key
		     WHERE p.tenant_id = $1 AND p.order_id = $2)`,
		tenantID, orderID).Scan(&p.InvoicedPaise, &p.JobWorkPaise, &p.PaymentsMade, &p.LeaksFoundPaise, &p.BankTransfers)
	p.ProfitPaise = p.InvoicedPaise - p.FabricCostPaise - p.JobWorkPaise
	return p, err
}

// SaveInbox stores a raw message. Returns false if this external ID was seen before.
func (s *Store) SaveInbox(ctx context.Context, tenantID, externalID, sender, body string) (string, bool, error) {
	var id string
	err := s.Pool.QueryRow(ctx, `INSERT INTO inbox_messages (tenant_id, external_id, sender, body)
		VALUES ($1, $2, $3, $4) ON CONFLICT (tenant_id, external_id) DO NOTHING RETURNING id`,
		tenantID, externalID, sender, body).Scan(&id)
	inserted := true
	if errors.Is(err, pgx.ErrNoRows) { // duplicate external id: seen before
		id, inserted, err = "", false, nil
	}
	if err != nil {
		return id, false, err
	}
	// No live view reads inbox_messages; the tenant-only hint is kept for
	// uniformity (see Store.changed).
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return id, inserted, nil
}

// UpdateInbox stores what the LLM extracted and where it was routed.
func (s *Store) UpdateInbox(ctx context.Context, tenantID, externalID, status string, extraction any) error {
	raw, _ := json.Marshal(extraction)
	_, err := s.Pool.Exec(ctx, `UPDATE inbox_messages SET status = $3, extraction = $4
		WHERE tenant_id = $1 AND external_id = $2`, tenantID, externalID, status, raw)
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: tenantID})
	return nil
}
