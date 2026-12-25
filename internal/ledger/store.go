// Package ledger is the factory's source of truth in PostgreSQL. Activities
// call it; workflows never touch it directly. Every write is idempotent so a
// Temporal retry can replay any activity safely.
package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// ErrNotFound is returned when a row does not exist for this tenant.
var ErrNotFound = errors.New("not found")

// Store wraps a pgx connection pool.
type Store struct {
	Pool *pgxpool.Pool
	// Changes, when set, receives an id-only hint after each write commits
	// (never inside a transaction). Nil means no hints. A sink must never
	// block or fail the write; see internal/changes.
	Changes changes.Sink
}

// changed forwards a post-commit hint to s.Changes, if any.
//
// Rules every mutating Store method follows (TestEveryWriteMethodPublishesChange
// keeps new methods honest):
//   - call it exactly once, after the write committed: after InTx/InTenantTx
//     returned nil or after the autocommit Exec/QueryRow().Scan succeeded, never
//     inside a transaction closure, and never when the write failed;
//   - always name the tenant; add the agent workflow ids whose session view the
//     write touches (Sessions), or AllSessions when they are not known;
//   - writes that no live view reads today (inbox rows, harness runs) still
//     publish a tenant-only hint: it is cheap, keeps the rule uniform, and a
//     future view of those tables gets push updates for free.
//
// A hint is advisory: a missed one only delays a view until its safety poll,
// a spurious one only costs a rebuild. The sink must never affect the write,
// so a panicking sink is contained here (the commit already happened).
func (s *Store) changed(ctx context.Context, c changes.Change) {
	if s == nil || s.Changes == nil {
		return
	}
	c.Tenant = changes.TenantKey(c.Tenant)
	if c.Tenant == "" {
		return
	}
	defer func() {
		if r := recover(); r != nil && sinkPanicLogged.CompareAndSwap(false, true) {
			slog.Error("ledger: change sink panicked; hint dropped (logged once)", "panic", fmt.Sprint(r))
		}
	}()
	s.Changes.Changed(ctx, c)
}

// sinkPanicLogged makes a misbehaving sink log once per process, not per write.
var sinkPanicLogged atomic.Bool

// sessionChange is a tenant change naming the agent workflow ids whose session
// view changed. Empty and duplicate ids are dropped.
func sessionChange(tenant string, workflowIDs ...string) changes.Change {
	return changes.Merge(changes.Change{Tenant: tenant, Sessions: workflowIDs}, changes.Change{})
}

// Open connects to Postgres with a production-tuned pgxpool sized for concurrent
// workers and parallel dashboard fan-out queries.
func Open(ctx context.Context, url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("ledger: parse config: %w", err)
	}
	cfg.MaxConns = int32(max(16, runtime.GOMAXPROCS(0)*4))
	cfg.MinConns = 4
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("ledger: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ledger: ping: %w", err)
	}
	return &Store{Pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.Pool.Close() }

// querier is satisfied by both the pool and a transaction.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// InTx runs fn inside a transaction: ledger write + audit event commit together or not at all.
func (s *Store) InTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.Pool, fn)
}

// InTenantTx runs fn inside a transaction with transaction-local PostgreSQL RLS
// context (`SET LOCAL app.tenant_id`), safe under PgBouncer transaction pooling.
func (s *Store) InTenantTx(ctx context.Context, tenantID string, fn func(tx pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenantID); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Event is one append-only audit record of an agent decision.
type Event struct {
	TenantID  string
	OrderID   string // optional
	Agent     string
	Kind      string
	Message   string
	Data      any
	DedupeKey string // deterministic per business action, so retries record once
}

func recordEvent(ctx context.Context, q querier, e Event) error {
	data, err := json.Marshal(orEmpty(e.Data))
	if err != nil {
		return err
	}
	_, err = q.Exec(ctx, `
		INSERT INTO agent_events (tenant_id, order_id, agent, kind, message, data, dedupe_key)
		VALUES ($1, NULLIF($2,'')::uuid, $3, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, dedupe_key) DO NOTHING`,
		e.TenantID, e.OrderID, e.Agent, e.Kind, e.Message, data, e.DedupeKey)
	return err
}

// RecordEvent writes an audit event outside of a larger transaction.
func (s *Store) RecordEvent(ctx context.Context, e Event) error {
	if err := recordEvent(ctx, s.Pool, e); err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: e.TenantID})
	return nil
}

// Message is an outbound WhatsApp message from an agent.
type Message struct {
	TenantID  string
	OrderID   string
	Name      string
	Phone     string
	Body      string
	DedupeKey string
}

func enqueueMessage(ctx context.Context, q querier, m Message) error {
	_, err := q.Exec(ctx, `
		INSERT INTO outbox_messages (tenant_id, order_id, recipient_name, recipient_phone, body, dedupe_key)
		VALUES ($1, NULLIF($2,'')::uuid, $3, $4, $5, $6)
		ON CONFLICT (tenant_id, dedupe_key) DO NOTHING`,
		m.TenantID, m.OrderID, m.Name, m.Phone, m.Body, m.DedupeKey)
	return err
}

// SendMessage queues an outbound message (idempotent).
func (s *Store) SendMessage(ctx context.Context, m Message) error {
	if err := enqueueMessage(ctx, s.Pool, m); err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: m.TenantID})
	return nil
}

// Finding is money the fleet caught leaking.
type Finding struct {
	TenantID    string
	OrderID     string
	LotID       string
	Kind        string
	AmountPaise int64
	Detail      string
	DedupeKey   string
}

func recordFinding(ctx context.Context, q querier, f Finding) error {
	_, err := q.Exec(ctx, `
		INSERT INTO leak_findings (tenant_id, order_id, lot_id, kind, amount_paise, detail, dedupe_key)
		VALUES ($1, NULLIF($2,'')::uuid, NULLIF($3,'')::uuid, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, dedupe_key) DO NOTHING`,
		f.TenantID, f.OrderID, f.LotID, f.Kind, f.AmountPaise, f.Detail, f.DedupeKey)
	return err
}

// RecordFinding stores a leak finding (idempotent).
func (s *Store) RecordFinding(ctx context.Context, f Finding) error {
	if err := recordFinding(ctx, s.Pool, f); err != nil {
		return err
	}
	s.changed(ctx, changes.Change{Tenant: f.TenantID})
	return nil
}

func orEmpty(v any) any {
	if v == nil {
		return map[string]any{}
	}
	return v
}

func isUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}
