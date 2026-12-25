package ledger

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// Memory is one long-term episodic fact distilled over months of factory operations.
type Memory struct {
	ID             string    `json:"id"`
	EntityType     string    `json:"entity_type"` // karigar | buyer | sku | factory
	EntityID       string    `json:"entity_id"`
	EntityName     string    `json:"entity_name"`
	Fact           string    `json:"fact"`
	Confidence     float64   `json:"confidence"`
	Observations   int       `json:"observations"`
	TaintLevel     string    `json:"taint_level"`
	LastObservedAt time.Time `json:"last_observed_at"`
}

// NewMemory writes or reinforces an episodic fact.
type NewMemory struct {
	TenantID   string
	EntityType string
	EntityID   string
	EntityName string
	Fact       string
	FactHash   string // optional deterministic key; defaults to hash of fact
	Confidence float64
	TaintLevel string
}

// Remember upserts an episodic memory. Re-observing the same fact increments
// observations and refreshes recency instead of creating noisy duplicates.
func (s *Store) Remember(ctx context.Context, m NewMemory) error {
	if strings.TrimSpace(m.Fact) == "" {
		return nil
	}
	hash := m.FactHash
	if hash == "" {
		sum := sha1.Sum([]byte(strings.ToLower(strings.TrimSpace(m.Fact))))
		hash = hex.EncodeToString(sum[:8])
	}
	conf := m.Confidence
	if conf <= 0 || conf > 1 {
		conf = 0.9
	}
	taint := m.TaintLevel
	if taint != "UNTRUSTED_EXTERNAL" {
		taint = "TRUSTED"
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO agent_memories (tenant_id, entity_type, entity_id, entity_name, fact, fact_hash, confidence, taint_level)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (tenant_id, entity_type, entity_id, fact_hash) DO UPDATE
		SET fact = EXCLUDED.fact,
		    confidence = GREATEST(agent_memories.confidence, EXCLUDED.confidence),
		    taint_level = CASE WHEN agent_memories.taint_level = 'UNTRUSTED_EXTERNAL' OR EXCLUDED.taint_level = 'UNTRUSTED_EXTERNAL' THEN 'UNTRUSTED_EXTERNAL' ELSE 'TRUSTED' END,
		    observations = agent_memories.observations + 1,
		    last_observed_at = now()`,
		m.TenantID, m.EntityType, m.EntityID, m.EntityName, m.Fact, hash, conf, taint)
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: m.TenantID})
	return nil
}

// RecallMemories fetches the top-K relevant memories for one entity (or all
// recent factory memories when entityID is empty).
func (s *Store) RecallMemories(ctx context.Context, tenantID, entityType, entityID string, limit int) ([]Memory, error) {
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	var (
		rows pgx.Rows
		err  error
	)
	if entityType != "" && entityID != "" {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, entity_type, entity_id, entity_name, fact, confidence::float8, observations, taint_level, last_observed_at
			FROM agent_memories
			WHERE tenant_id = $1 AND entity_type = $2
			  AND (lower(entity_id) = lower($3) OR lower(entity_name) = lower($3))
			ORDER BY observations DESC, last_observed_at DESC LIMIT $4`,
			tenantID, entityType, entityID, limit)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, entity_type, entity_id, entity_name, fact, confidence::float8, observations, taint_level, last_observed_at
			FROM agent_memories
			WHERE tenant_id = $1
			ORDER BY last_observed_at DESC, observations DESC LIMIT $2`,
			tenantID, limit)
	}
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Memory])
}

// OverdueInvoice is an unpaid buyer invoice past its due date.
type OverdueInvoice struct {
	InvoiceNo   string    `json:"invoice_no"`
	OrderID     string    `json:"order_id"`
	OrderCode   string    `json:"order_code"`
	BuyerName   string    `json:"buyer_name"`
	BuyerPhone  string    `json:"buyer_phone"`
	AmountPaise int64     `json:"amount_paise"`
	DueDate     time.Time `json:"due_date"`
}

// QualityAlert flags a karigar whose rework ratio crossed the watch threshold.
type QualityAlert struct {
	KarigarID     string  `json:"karigar_id"`
	Name          string  `json:"name"`
	Role          string  `json:"role"`
	ReworkCount   int     `json:"rework_count"`
	CompletedLots int     `json:"completed_lots"`
	ReworkPct     float64 `json:"rework_pct"`
}

// FactorySnapshot is a compact operational brief for proactive sweeps and agents.
type FactorySnapshot struct {
	ActiveOrders    int              `json:"active_orders"`
	OpenLots        int              `json:"open_lots"`
	LateLots        int              `json:"late_lots"`
	OpenEscalations int              `json:"open_escalations"`
	LowStock        []StockItem      `json:"low_stock"`
	QualityAlerts   []QualityAlert   `json:"quality_alerts"`
	OverdueInvoices []OverdueInvoice `json:"overdue_invoices"`
}

// FactorySnapshot gathers everything the FactorySupervisorWorkflow needs for
// standups, stock watchdogs, quality reviews, and invoice chasing.
func (s *Store) FactorySnapshot(ctx context.Context, tenantID string) (FactorySnapshot, error) {
	var snap FactorySnapshot
	if err := s.Pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM orders WHERE tenant_id = $1 AND status NOT IN ('DELIVERED','REJECTED','CANCELLED')),
		(SELECT COUNT(*) FROM lots WHERE tenant_id = $1 AND status IN ('ISSUED','LATE')),
		(SELECT COUNT(*) FROM lots WHERE tenant_id = $1 AND status = 'LATE'),
		(SELECT COUNT(*) FROM escalations WHERE tenant_id = $1 AND status = 'OPEN')`, tenantID).
		Scan(&snap.ActiveOrders, &snap.OpenLots, &snap.LateLots, &snap.OpenEscalations); err != nil {
		return snap, err
	}

	stock, err := s.ListStock(ctx, tenantID)
	if err != nil {
		return snap, err
	}
	for _, st := range stock {
		if st.LowStock {
			snap.LowStock = append(snap.LowStock, st)
		}
	}

	rows, err := s.Pool.Query(ctx, `
		SELECT id, name, role, rework_count, completed_lots,
		       ROUND(100.0 * rework_count / GREATEST(completed_lots, 1), 1)::float8 AS pct
		FROM karigars
		WHERE tenant_id = $1 AND completed_lots >= 3 AND (rework_count::float8 / GREATEST(completed_lots, 1)) >= 0.25
		ORDER BY pct DESC`, tenantID)
	if err != nil {
		return snap, err
	}
	if snap.QualityAlerts, err = pgx.CollectRows(rows, pgx.RowToStructByPos[QualityAlert]); err != nil {
		return snap, err
	}

	rows, err = s.Pool.Query(ctx, `
		SELECT i.invoice_no, i.order_id, o.order_code, o.buyer_name, o.buyer_phone, i.amount_paise, i.due_date
		FROM invoices i JOIN orders o ON o.id = i.order_id
		WHERE i.tenant_id = $1 AND i.status <> 'PAID' AND i.due_date < now()
		ORDER BY i.due_date ASC LIMIT 20`, tenantID)
	if err != nil {
		return snap, err
	}
	snap.OverdueInvoices, err = pgx.CollectRows(rows, pgx.RowToStructByPos[OverdueInvoice])
	return snap, err
}
