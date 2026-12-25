package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// Payment states.
const (
	PayNeedsApproval = "NEEDS_APPROVAL"
	PayPending       = "PENDING"
	PayPaid          = "PAID"
	PayRejected      = "REJECTED"
)

// PaymentIntent is the Finance agent's request to pay a karigar for a lot.
type PaymentIntent struct {
	TenantID       string
	OrderID        string
	LotID          string
	KarigarID      string
	Stage          string
	ChallanNo      string
	AmountPaise    int64
	IdempotencyKey string
	NeedsApproval  bool
}

// Payment is a payments row.
type Payment struct {
	ID             string
	Status         string
	AmountPaise    int64
	ChallanNo      string
	IdempotencyKey string
	BankRef        string
}

// ReserveOutcome tells the Finance agent what the ledger decided.
type ReserveOutcome string

const (
	ReserveCreated   ReserveOutcome = "CREATED"   // new payment row; go pay
	ReserveResumed   ReserveOutcome = "RESUMED"   // same idempotency key: a retry, continue where we left off
	ReserveDuplicate ReserveOutcome = "DUPLICATE" // a DIFFERENT bill for an already-paid lot: block it
)

// ReservePayment is the heart of exactly-once payouts. It writes intent BEFORE
// money moves. UNIQUE (tenant_id, lot_id, stage) means two workers racing on the
// same lot cannot both win, and a second bill for the same lot is detected.
func (s *Store) ReservePayment(ctx context.Context, in PaymentIntent) (Payment, ReserveOutcome, error) {
	status := PayPending
	if in.NeedsApproval {
		status = PayNeedsApproval
	}
	var p Payment
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO payments (tenant_id, order_id, lot_id, karigar_id, stage, challan_no, amount_paise, status, idempotency_key)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT DO NOTHING
		RETURNING id, status, amount_paise, challan_no, idempotency_key, COALESCE(bank_ref,'')`,
		in.TenantID, in.OrderID, in.LotID, in.KarigarID, in.Stage, in.ChallanNo, in.AmountPaise, status, in.IdempotencyKey).
		Scan(&p.ID, &p.Status, &p.AmountPaise, &p.ChallanNo, &p.IdempotencyKey, &p.BankRef)
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: in.TenantID})
		return p, ReserveCreated, nil
	}
	// The RESUMED/DUPLICATE outcomes below wrote nothing (ON CONFLICT DO
	// NOTHING), so they publish no hint.
	if !errors.Is(err, pgx.ErrNoRows) {
		return p, "", err
	}
	// Conflict: an active/settled payment already exists for this lot+stage.
	err = s.Pool.QueryRow(ctx, `
		SELECT id, status, amount_paise, challan_no, idempotency_key, COALESCE(bank_ref,'')
		FROM payments WHERE tenant_id = $1 AND lot_id = $2 AND stage = $3 AND status <> 'REJECTED'`,
		in.TenantID, in.LotID, in.Stage).
		Scan(&p.ID, &p.Status, &p.AmountPaise, &p.ChallanNo, &p.IdempotencyKey, &p.BankRef)
	if err != nil {
		return p, "", fmt.Errorf("reserve payment: conflict lookup: %w", err)
	}
	if p.IdempotencyKey == in.IdempotencyKey {
		return p, ReserveResumed, nil
	}
	return p, ReserveDuplicate, nil
}

// SetPaymentStatus records the owner's approval or rejection.
func (s *Store) SetPaymentStatus(ctx context.Context, tenantID, paymentID, status string, e Event) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE payments SET status = $3, updated_at = now()
			WHERE tenant_id = $1 AND id = $2 AND status <> 'PAID'`, tenantID, paymentID, status); err != nil {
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

// MarkPaid closes the loop after the bank confirms. Idempotent.
func (s *Store) MarkPaid(ctx context.Context, tenantID, paymentID, bankRef string, e Event, msg Message) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE payments SET status = 'PAID', bank_ref = $3, updated_at = now()
			WHERE tenant_id = $1 AND id = $2`, tenantID, paymentID, bankRef); err != nil {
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

// KarigarContact returns name and phone for messages.
func (s *Store) KarigarContact(ctx context.Context, tenantID, karigarID string) (name, phone string, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT name, phone FROM karigars WHERE tenant_id = $1 AND id = $2`,
		tenantID, karigarID).Scan(&name, &phone)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return
}
