package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// Tenant is one factory using Sutr.
type Tenant struct {
	ID         string        `json:"id"`
	Name       string        `json:"name"`
	OwnerName  string        `json:"owner_name"`
	OwnerPhone string        `json:"owner_phone"`
	Policy     domain.Policy `json:"policy"`
}

// GetTenant loads a factory and its autonomy blueprint.
func (s *Store) GetTenant(ctx context.Context, tenantID string) (Tenant, error) {
	var t Tenant
	var raw []byte
	err := s.Pool.QueryRow(ctx,
		`SELECT id, name, owner_name, owner_phone, policy FROM tenants WHERE id = $1`, tenantID).
		Scan(&t.ID, &t.Name, &t.OwnerName, &t.OwnerPhone, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	if err != nil {
		return t, err
	}
	if err := json.Unmarshal(raw, &t.Policy); err != nil {
		return t, fmt.Errorf("tenant %s: bad policy: %w", tenantID, err)
	}
	return t, nil
}

// ListTenants loads all factories so the worker can bootstrap permanent
// supervisor entity workflows and proactive schedules for every tenant.
func (s *Store) ListTenants(ctx context.Context) ([]Tenant, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, name, owner_name, owner_phone, policy FROM tenants ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Tenant, error) {
		var t Tenant
		var raw []byte
		if err := r.Scan(&t.ID, &t.Name, &t.OwnerName, &t.OwnerPhone, &raw); err != nil {
			return t, err
		}
		return t, json.Unmarshal(raw, &t.Policy)
	})
}

// NewOrder is a buyer order as captured by the API or Sales agent.
type NewOrder struct {
	TenantID       string
	BuyerName      string
	BuyerPhone     string
	ItemName       string
	Quantity       int
	UnitPricePaise int64
	FabricSKU      string
	DueDate        time.Time
	IdempotencyKey string
}

// Order is an order row.
type Order struct {
	ID             string    `json:"id"`
	TenantID       string    `json:"tenant_id"`
	Code           string    `json:"order_code"`
	BuyerName      string    `json:"buyer_name"`
	BuyerPhone     string    `json:"buyer_phone"`
	ItemName       string    `json:"item_name"`
	Quantity       int       `json:"quantity"`
	UnitPricePaise int64     `json:"unit_price_paise"`
	FabricSKU      string    `json:"fabric_sku"`
	DueDate        time.Time `json:"due_date"`
	Status         string    `json:"status"`
	CurrentStage   string    `json:"current_stage"`
	WorkflowID     string    `json:"workflow_id"`
	CreatedAt      time.Time `json:"created_at"`
}

const orderCols = `id, tenant_id, order_code, buyer_name, buyer_phone, item_name, quantity,
	unit_price_paise, fabric_sku, due_date, status, current_stage, workflow_id, created_at`

func scanOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.TenantID, &o.Code, &o.BuyerName, &o.BuyerPhone, &o.ItemName, &o.Quantity,
		&o.UnitPricePaise, &o.FabricSKU, &o.DueDate, &o.Status, &o.CurrentStage, &o.WorkflowID, &o.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrNotFound
	}
	return o, err
}

// CreateOrder inserts an order idempotently when IdempotencyKey is set.
func (s *Store) CreateOrder(ctx context.Context, n NewOrder) (Order, error) {
	id := uuid.NewString()
	sku := n.FabricSKU
	if sku == "" {
		sku = "cambric-ivory"
	}
	var (
		o   Order
		err error
	)
	if n.IdempotencyKey != "" {
		o, err = scanOrder(s.Pool.QueryRow(ctx, `
			INSERT INTO orders (id, tenant_id, buyer_name, buyer_phone, item_name, quantity, unit_price_paise, fabric_sku, due_date, workflow_id, idempotency_key)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL
			DO UPDATE SET updated_at = orders.updated_at
			RETURNING `+orderCols,
			id, n.TenantID, n.BuyerName, n.BuyerPhone, n.ItemName, n.Quantity, n.UnitPricePaise, sku, n.DueDate, "order:"+id, n.IdempotencyKey))
	} else {
		o, err = scanOrder(s.Pool.QueryRow(ctx, `
			INSERT INTO orders (id, tenant_id, buyer_name, buyer_phone, item_name, quantity, unit_price_paise, fabric_sku, due_date, workflow_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			RETURNING `+orderCols,
			id, n.TenantID, n.BuyerName, n.BuyerPhone, n.ItemName, n.Quantity, n.UnitPricePaise, sku, n.DueDate, "order:"+id))
	}
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: n.TenantID})
	}
	return o, err
}

// GetOrder loads an order scoped to its tenant.
func (s *Store) GetOrder(ctx context.Context, tenantID, orderID string) (Order, error) {
	return scanOrder(s.Pool.QueryRow(ctx,
		`SELECT `+orderCols+` FROM orders WHERE tenant_id = $1 AND id = $2`, tenantID, orderID))
}

// GetOrderByCode resolves "K1001" to an order.
func (s *Store) GetOrderByCode(ctx context.Context, tenantID, code string) (Order, error) {
	return scanOrder(s.Pool.QueryRow(ctx,
		`SELECT `+orderCols+` FROM orders WHERE tenant_id = $1 AND upper(order_code) = upper($2)`, tenantID, code))
}

// SaveAssessment stores the Order agent's computed go/no-go.
func (s *Store) SaveAssessment(ctx context.Context, tenantID, orderID string, a domain.Assessment, e Event) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		raw, _ := json.Marshal(a)
		if _, err := tx.Exec(ctx, `UPDATE orders SET assessment = $3, updated_at = now()
			WHERE tenant_id = $1 AND id = $2`, tenantID, orderID, raw); err != nil {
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

// SetOrderStatus moves an order through its lifecycle and records why.
func (s *Store) SetOrderStatus(ctx context.Context, tenantID, orderID, status, stage string, e Event) error {
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE orders SET status = $3, current_stage = $4, updated_at = now()
			WHERE tenant_id = $1 AND id = $2`, tenantID, orderID, status, stage); err != nil {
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
