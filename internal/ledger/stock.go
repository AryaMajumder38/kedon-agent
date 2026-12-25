package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// StockItem is one fabric SKU in a factory's warehouse.
type StockItem struct {
	SKU          string    `json:"sku"`
	Name         string    `json:"name"`
	Available    float64   `json:"available_meters"`
	Reserved     float64   `json:"reserved_meters"`
	ReorderPoint float64   `json:"reorder_point_meters"`
	LowStock     bool      `json:"low_stock"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// StockIntent is a reservation, consumption, release, or restock request.
type StockIntent struct {
	TenantID       string
	OrderID        string
	OrderCode      string
	SKU            string
	Meters         float64
	IdempotencyKey string
}

// StockReservationResult tells the Fabric/Order agent whether the row-locked
// reservation succeeded or how many meters are short.
type StockReservationResult struct {
	Reserved        bool    `json:"reserved"`
	AlreadyReserved bool    `json:"already_reserved"`
	AvailableAfter  float64 `json:"available_after"`
	ShortBy         float64 `json:"short_by"`
	LowStockAlert   bool    `json:"low_stock_alert"`
}

// ReserveStock locks ONLY the single (tenant_id, sku) row in Postgres via
// SELECT ... FOR UPDATE for ~2ms, checks available_meters >= needed, moves
// meters from available -> reserved, appends an immutable RESERVE movement,
// and releases the lock on commit. Safe across 100 concurrent Go workers.
func (s *Store) ReserveStock(ctx context.Context, in StockIntent) (StockReservationResult, error) {
	var res StockReservationResult
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		// 1. Idempotency check: if Temporal retried this activity, don't deduct twice.
		var existing float64
		err := tx.QueryRow(ctx, `SELECT meters::float8 FROM stock_movements
			WHERE tenant_id = $1 AND idempotency_key = $2`, in.TenantID, in.IdempotencyKey).Scan(&existing)
		if err == nil {
			res.Reserved, res.AlreadyReserved = true, true
			_ = tx.QueryRow(ctx, `SELECT available_meters::float8 FROM fabric_stock
				WHERE tenant_id = $1 AND sku = $2`, in.TenantID, in.SKU).Scan(&res.AvailableAfter)
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		// 2. Row-level lock: other orders for THIS SKU wait ~2ms; other SKUs & factories never block.
		var avail, reorder float64
		var name string
		err = tx.QueryRow(ctx, `SELECT name, available_meters::float8, reorder_point_meters::float8
			FROM fabric_stock WHERE tenant_id = $1 AND sku = $2 FOR UPDATE`, in.TenantID, in.SKU).
			Scan(&name, &avail, &reorder)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: fabric SKU %q", ErrNotFound, in.SKU)
		}
		if err != nil {
			return err
		}

		if avail+1e-9 < in.Meters {
			res.Reserved = false
			res.AvailableAfter = round2(avail)
			res.ShortBy = round2(in.Meters - avail)
			return nil
		}

		// 3. Deduct available -> reserved and append immutable movement in the same tx.
		if _, err := tx.Exec(ctx, `UPDATE fabric_stock
			SET available_meters = available_meters - $3,
			    reserved_meters  = reserved_meters  + $3,
			    updated_at       = now()
			WHERE tenant_id = $1 AND sku = $2`, in.TenantID, in.SKU, in.Meters); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO stock_movements (tenant_id, sku, order_id, direction, meters, idempotency_key)
			VALUES ($1, $2, NULLIF($3,'')::uuid, 'RESERVE', $4, $5)`,
			in.TenantID, in.SKU, in.OrderID, in.Meters, in.IdempotencyKey); err != nil {
			return err
		}

		res.Reserved = true
		res.AvailableAfter = round2(avail - in.Meters)
		res.LowStockAlert = res.AvailableAfter <= reorder

		msg := fmt.Sprintf("Reserved %.2f m of %s (%s) for order %s. Warehouse remaining: %.2f m.",
			in.Meters, name, in.SKU, in.OrderCode, res.AvailableAfter)
		if res.LowStockAlert {
			msg += fmt.Sprintf(" Low-stock alert (below %.0f m reorder point).", reorder)
		}
		return recordEvent(ctx, tx, Event{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "stock_reserved",
			Message: msg, Data: res, DedupeKey: "stock-res:" + in.IdempotencyKey,
		})
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: in.TenantID})
	}
	return res, err
}

// ReleaseStock is the Saga compensation when an order is cancelled or rejected
// after reserving fabric. Idempotent and consumption-safe: locks the SKU row
// FIRST, refuses to release if a CONSUME movement already exists (preventing
// phantom inventory), and no-ops cleanly if nothing was reserved.
func (s *Store) ReleaseStock(ctx context.Context, in StockIntent, reserveKey string) (bool, error) {
	released := false
	err := s.InTenantTx(ctx, in.TenantID, func(tx pgx.Tx) error {
		// Lock SKU row FIRST to serialize against concurrent ConsumeStock / ReserveStock.
		var name string
		var avail float64
		if err := tx.QueryRow(ctx, `SELECT name, available_meters::float8 FROM fabric_stock
			WHERE tenant_id = $1 AND sku = $2 FOR UPDATE`, in.TenantID, in.SKU).Scan(&name, &avail); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		// Already released?
		var dummy int
		err := tx.QueryRow(ctx, `SELECT 1 FROM stock_movements WHERE tenant_id = $1 AND idempotency_key = $2`,
			in.TenantID, in.IdempotencyKey).Scan(&dummy)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// Refuse to release if fabric was already consumed into production (prevents phantom stock).
		if in.OrderID != "" {
			err = tx.QueryRow(ctx, `SELECT 1 FROM stock_movements
				WHERE tenant_id = $1 AND order_id = $2::uuid AND sku = $3 AND direction = 'CONSUME'`,
				in.TenantID, in.OrderID, in.SKU).Scan(&dummy)
			if err == nil {
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		// Only release if a matching RESERVE exists.
		var reservedMeters float64
		err = tx.QueryRow(ctx, `SELECT meters::float8 FROM stock_movements
			WHERE tenant_id = $1 AND idempotency_key = $2 AND direction = 'RESERVE'`,
			in.TenantID, reserveKey).Scan(&reservedMeters)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // nothing was reserved; no-op compensation
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE fabric_stock
			SET available_meters = available_meters + $3,
			    reserved_meters  = GREATEST(0, reserved_meters - $3),
			    updated_at       = now()
			WHERE tenant_id = $1 AND sku = $2`, in.TenantID, in.SKU, reservedMeters); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO stock_movements (tenant_id, sku, order_id, direction, meters, idempotency_key)
			VALUES ($1, $2, NULLIF($3,'')::uuid, 'RELEASE', $4, $5)`,
			in.TenantID, in.SKU, in.OrderID, reservedMeters, in.IdempotencyKey); err != nil {
			return err
		}
		released = true
		return recordEvent(ctx, tx, Event{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "stock_released",
			Message: fmt.Sprintf("Saga compensation: released %.2f m of %s back to warehouse (now %.2f m available).",
				reservedMeters, name, round2(avail+reservedMeters)),
			DedupeKey: "stock-rel:" + in.IdempotencyKey,
		})
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: in.TenantID})
	}
	return released, err
}

// ConsumeStock marks reserved fabric as physically issued to the first stage.
// Locks the SKU row first so concurrent ReleaseStock sees the CONSUME atomically.
func (s *Store) ConsumeStock(ctx context.Context, in StockIntent) error {
	err := s.InTenantTx(ctx, in.TenantID, func(tx pgx.Tx) error {
		var dummy float64
		if err := tx.QueryRow(ctx, `SELECT reserved_meters::float8 FROM fabric_stock
			WHERE tenant_id = $1 AND sku = $2 FOR UPDATE`, in.TenantID, in.SKU).Scan(&dummy); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO stock_movements (tenant_id, sku, order_id, direction, meters, idempotency_key)
			VALUES ($1, $2, NULLIF($3,'')::uuid, 'CONSUME', $4, $5)
			ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
			in.TenantID, in.SKU, in.OrderID, in.Meters, in.IdempotencyKey)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE fabric_stock
			SET reserved_meters = GREATEST(0, reserved_meters - $3), updated_at = now()
			WHERE tenant_id = $1 AND sku = $2`, in.TenantID, in.SKU, in.Meters); err != nil {
			return err
		}
		return recordEvent(ctx, tx, Event{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "stock_consumed",
			Message:   fmt.Sprintf("Issued %.2f m of %s from reserved warehouse stock into production.", in.Meters, in.SKU),
			DedupeKey: "stock-con:" + in.IdempotencyKey,
		})
	})
	if err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: in.TenantID})
	return nil
}

// RestockFabric records newly arrived fabric rolls (e.g. from a Purchase Order).
func (s *Store) RestockFabric(ctx context.Context, in StockIntent) (float64, error) {
	var availAfter float64
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO stock_movements (tenant_id, sku, order_id, direction, meters, idempotency_key)
			VALUES ($1, $2, NULLIF($3,'')::uuid, 'INBOUND', $4, $5)
			ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
			in.TenantID, in.SKU, in.OrderID, in.Meters, in.IdempotencyKey)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			if err := tx.QueryRow(ctx, `UPDATE fabric_stock
				SET available_meters = available_meters + $3, updated_at = now()
				WHERE tenant_id = $1 AND sku = $2 RETURNING available_meters::float8`,
				in.TenantID, in.SKU, in.Meters).Scan(&availAfter); err != nil {
				return err
			}
			return recordEvent(ctx, tx, Event{
				TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "stock_restocked",
				Message:   fmt.Sprintf("Inbound fabric received: +%.2f m of %s (warehouse now %.2f m).", in.Meters, in.SKU, round2(availAfter)),
				DedupeKey: "stock-in:" + in.IdempotencyKey,
			})
		}
		return tx.QueryRow(ctx, `SELECT available_meters::float8 FROM fabric_stock
			WHERE tenant_id = $1 AND sku = $2`, in.TenantID, in.SKU).Scan(&availAfter)
	})
	if err == nil {
		s.changed(ctx, changes.Change{Tenant: in.TenantID})
	}
	return round2(availAfter), err
}

// ListStock returns all fabric SKUs for a factory.
func (s *Store) ListStock(ctx context.Context, tenantID string) ([]StockItem, error) {
	rows, err := s.Pool.Query(ctx, `SELECT sku, name, available_meters::float8, reserved_meters::float8,
		reorder_point_meters::float8, (available_meters <= reorder_point_meters), updated_at
		FROM fabric_stock WHERE tenant_id = $1 ORDER BY sku`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[StockItem])
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
