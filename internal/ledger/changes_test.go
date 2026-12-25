package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
)

// recSink records every hint. probe, when set, runs inside Changed on a
// different pool connection, so it only sees committed rows: a probe that
// observes the write proves the hint was sent after the commit.
type recSink struct {
	mu     sync.Mutex
	got    []changes.Change
	probe  func(changes.Change) error
	probed []error
}

func (r *recSink) Changed(_ context.Context, c changes.Change) {
	r.mu.Lock()
	probe := r.probe
	r.mu.Unlock()
	var perr error
	if probe != nil {
		perr = probe(c)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, c)
	r.probed = append(r.probed, perr)
}

func (r *recSink) setProbe(p func(changes.Change) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.probe = p
}

// take returns and clears what was recorded.
func (r *recSink) take() ([]changes.Change, []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	got, probed := r.got, r.probed
	r.got, r.probed, r.probe = nil, nil, nil
	return got, probed
}

// expectOne asserts exactly one hint equal to want and a passing probe.
func (r *recSink) expectOne(t *testing.T, what string, want changes.Change) {
	t.Helper()
	got, probed := r.take()
	if len(got) != 1 {
		t.Fatalf("%s: want exactly 1 change, got %d: %+v", what, len(got), got)
	}
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("%s: change = %+v, want %+v", what, got[0], want)
	}
	if probed[0] != nil {
		t.Fatalf("%s: write not visible when the hint was sent (published before commit?): %v", what, probed[0])
	}
}

// expectNone asserts that a failed write published nothing.
func (r *recSink) expectNone(t *testing.T, what string) {
	t.Helper()
	if got, _ := r.take(); len(got) != 0 {
		t.Fatalf("%s: failed write must publish nothing, got %+v", what, got)
	}
}

func hookedStore(t *testing.T) (*ledger.Store, *recSink) {
	t.Helper()
	s := openStore(t)
	rec := &recSink{}
	s.Changes = rec
	return s, rec
}

const unknownTenant = "00000000-0000-0000-0000-0000000000ff"

func TestChangeHooks_AutocommitWrites(t *testing.T) {
	s, rec := hookedStore(t)
	ctx := context.Background()
	tenantOnly := changes.Change{Tenant: demoTenant}

	o, err := s.CreateOrder(ctx, ledger.NewOrder{TenantID: demoTenant, BuyerName: "Hook Buyer", ItemName: "kurtas",
		Quantity: 10, UnitPricePaise: 1000, DueDate: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "CreateOrder", tenantOnly)

	if _, err := s.CreateOrder(ctx, ledger.NewOrder{TenantID: unknownTenant, BuyerName: "x", ItemName: "x",
		Quantity: 1, DueDate: time.Now()}); err == nil {
		t.Fatal("CreateOrder for an unknown tenant must fail (FK)")
	}
	rec.expectNone(t, "CreateOrder unknown tenant")

	if err := s.RecordEvent(ctx, ledger.Event{TenantID: demoTenant, OrderID: o.ID, Agent: "test", Kind: "test",
		Message: "hook", DedupeKey: "hook-ev:" + o.ID}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "RecordEvent", tenantOnly)

	// Session-scoped writes name their workflow ids.
	stamp := time.Now().UnixNano()
	parent := fmt.Sprintf("agent:%s:manager:hook-%d", demoTenant, stamp)
	wf := fmt.Sprintf("agent:%s:ops:hook-%d", demoTenant, stamp)
	if err := s.UpsertAgentSession(ctx, ledger.AgentSession{WorkflowID: parent, TenantID: demoTenant,
		AgentName: "manager", Goal: "hook parent"}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "UpsertAgentSession (root)", changes.Change{Tenant: demoTenant, Sessions: []string{parent}})

	rec.setProbe(func(changes.Change) error {
		_, err := s.GetAgentSession(ctx, demoTenant, wf)
		return err
	})
	if err := s.UpsertAgentSession(ctx, ledger.AgentSession{WorkflowID: wf, TenantID: demoTenant,
		AgentName: "ops", Goal: "hook child", ParentWorkflowID: parent}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "UpsertAgentSession (child)", changes.Change{Tenant: demoTenant, Sessions: []string{wf, parent}})

	if err := s.AppendAgentTurn(ctx, ledger.AgentTurn{TenantID: demoTenant, WorkflowID: wf, TurnNo: 1,
		Role: "assistant", Content: "hi"}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "AppendAgentTurn", changes.Change{Tenant: demoTenant, Sessions: []string{wf}})

	if err := s.AppendAgentTurn(ctx, ledger.AgentTurn{TenantID: demoTenant, WorkflowID: wf + ":missing", TurnNo: 1,
		Role: "assistant"}); err == nil {
		t.Fatal("AppendAgentTurn for an unknown session must fail (FK)")
	}
	rec.expectNone(t, "AppendAgentTurn unknown session")

	key := fmt.Sprintf("hook-idem-%d", stamp)
	claim := ledger.ToolExecution{TenantID: demoTenant, WorkflowID: wf, AgentName: "ops", TurnNo: 1, ToolCallID: "tc1",
		ToolName: "list_open_lots", RiskTier: "TIER_0_READ", IdempotencyKey: key, ArgsHash: "h", PolicyVerdict: "ALLOW"}
	if _, _, err := s.ClaimToolExecution(ctx, claim); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "ClaimToolExecution", changes.Change{Tenant: demoTenant, Sessions: []string{wf}})

	// CompleteToolExecution learns the workflow id via RETURNING.
	rec.setProbe(func(changes.Change) error {
		var status string
		if err := s.Pool.QueryRow(ctx, `SELECT status FROM tool_executions WHERE tenant_id = $1 AND idempotency_key = $2`,
			demoTenant, key).Scan(&status); err != nil {
			return err
		}
		if status != "EXECUTED" {
			return fmt.Errorf("status %q not committed yet", status)
		}
		return nil
	})
	if err := s.CompleteToolExecution(ctx, demoTenant, key, "EXECUTED", map[string]any{"ok": true}, ""); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "CompleteToolExecution", changes.Change{Tenant: demoTenant, Sessions: []string{wf}})

	if err := s.CompleteToolExecution(ctx, demoTenant, key+"-missing", "EXECUTED", nil, ""); err != nil {
		t.Fatalf("CompleteToolExecution of an unknown key keeps returning nil, got %v", err)
	}
	rec.expectNone(t, "CompleteToolExecution unknown key (nothing written)")

	// Zero increments: exercises the write without touching the demo budget.
	if _, err := s.RecordDailyUsage(ctx, demoTenant, 0, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "RecordDailyUsage", changes.Change{Tenant: demoTenant, AllSessions: true})

	// Escalations: open names the asking workflow; resolve finds it via RETURNING.
	escID, err := s.OpenEscalation(ctx, ledger.NewEscalation{TenantID: demoTenant, OrderID: o.ID, WorkflowID: wf,
		Agent: "ops", Kind: "test", Question: "ok?", Options: []string{"yes", "no"}, DedupeKey: "hook-esc:" + o.ID},
		ledger.Message{TenantID: demoTenant, OrderID: o.ID, Name: "Owner", Phone: "+910000000000", Body: "ok?"})
	if err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "OpenEscalation (InTx)", changes.Change{Tenant: demoTenant, Sessions: []string{wf}})

	rec.setProbe(func(changes.Change) error {
		e, err := s.GetEscalation(ctx, demoTenant, escID)
		if err != nil {
			return err
		}
		if e.Status != "RESOLVED" {
			return fmt.Errorf("escalation status %q not committed yet", e.Status)
		}
		return nil
	})
	if err := s.ResolveEscalation(ctx, demoTenant, escID, "yes", ""); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "ResolveEscalation", changes.Change{Tenant: demoTenant, Sessions: []string{wf}})

	if err := s.ResolveEscalation(ctx, demoTenant, escID, "no", ""); !errors.Is(err, ledger.ErrAlreadyResolved) {
		t.Fatalf("second resolve: want ErrAlreadyResolved, got %v", err)
	}
	rec.expectNone(t, "ResolveEscalation twice")
}

func TestChangeHooks_TransactionalWrites(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	o, lot := fixtureLot(t, s) // fixture writes happen before the sink is attached
	sku := fmt.Sprintf("hook-sku-%d", time.Now().UnixNano())
	if _, err := s.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters, reorder_point_meters)
		VALUES ($1, $2, 'Hook Roll', 100.00, 10.00)`, demoTenant, sku); err != nil {
		t.Fatal(err)
	}
	rec := &recSink{}
	s.Changes = rec
	tenantOnly := changes.Change{Tenant: demoTenant}
	available := func() (float64, error) {
		var v float64
		err := s.Pool.QueryRow(ctx, `SELECT available_meters::float8 FROM fabric_stock WHERE tenant_id = $1 AND sku = $2`,
			demoTenant, sku).Scan(&v)
		return v, err
	}

	// InTx: the restock is visible on another connection when the hint fires.
	rec.setProbe(func(changes.Change) error {
		v, err := available()
		if err == nil && v != 150 {
			err = fmt.Errorf("available %.2f, want 150 (published before commit?)", v)
		}
		return err
	})
	got, err := s.RestockFabric(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 50, IdempotencyKey: "hook-in:" + sku})
	if err != nil || got != 150 {
		t.Fatalf("RestockFabric = %v, %v", got, err)
	}
	rec.expectOne(t, "RestockFabric (InTx)", tenantOnly)

	res, err := s.ReserveStock(ctx, ledger.StockIntent{TenantID: demoTenant, OrderID: o.ID, OrderCode: o.Code, SKU: sku,
		Meters: 40, IdempotencyKey: "hook-res:" + sku})
	if err != nil || !res.Reserved {
		t.Fatalf("ReserveStock = %+v, %v", res, err)
	}
	rec.expectOne(t, "ReserveStock (InTx)", tenantOnly)

	if _, err := s.ReserveStock(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku + "-missing", Meters: 1,
		IdempotencyKey: "hook-res-missing:" + sku}); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("ReserveStock unknown SKU: want ErrNotFound, got %v", err)
	}
	rec.expectNone(t, "ReserveStock unknown SKU (rolled back)")

	// InTenantTx.
	rec.setProbe(func(changes.Change) error {
		var n int
		err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM stock_movements WHERE tenant_id = $1 AND idempotency_key = $2`,
			demoTenant, "hook-con:"+sku).Scan(&n)
		if err == nil && n != 1 {
			err = fmt.Errorf("CONSUME movement not committed (count %d)", n)
		}
		return err
	})
	if err := s.ConsumeStock(ctx, ledger.StockIntent{TenantID: demoTenant, OrderID: o.ID, SKU: sku, Meters: 40,
		IdempotencyKey: "hook-con:" + sku}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "ConsumeStock (InTenantTx)", tenantOnly)

	if err := s.ConsumeStock(ctx, ledger.StockIntent{TenantID: demoTenant, OrderID: o.ID, SKU: sku + "-missing", Meters: 1,
		IdempotencyKey: "hook-con-missing:" + sku}); err == nil {
		t.Fatal("ConsumeStock of an unknown SKU must fail")
	}
	rec.expectNone(t, "ConsumeStock unknown SKU (rolled back)")

	released, err := s.ReleaseStock(ctx, ledger.StockIntent{TenantID: demoTenant, OrderID: o.ID, SKU: sku, Meters: 40,
		IdempotencyKey: "hook-rel:" + sku}, "hook-res:"+sku)
	if err != nil || released {
		t.Fatalf("ReleaseStock after consume = %v, %v (must be refused)", released, err)
	}
	rec.expectOne(t, "ReleaseStock (InTenantTx, committed no-op)", tenantOnly)

	statusEvent := ledger.Event{TenantID: demoTenant, OrderID: o.ID, Agent: "test", Kind: "test", Message: "hook",
		DedupeKey: "hook-status:" + o.ID}
	if err := s.SetOrderStatus(ctx, demoTenant, o.ID, domain.OrderInProgress, "stitch", statusEvent); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "SetOrderStatus (InTx)", tenantOnly)

	if err := s.SetOrderStatus(ctx, demoTenant, o.ID, "NOT_A_STATUS", "stitch", statusEvent); err == nil {
		t.Fatal("SetOrderStatus with an invalid status must fail (CHECK)")
	}
	rec.expectNone(t, "SetOrderStatus invalid status (rolled back)")

	if err := s.MarkLotLate(ctx, demoTenant, lot.LotID, 1,
		ledger.Event{TenantID: demoTenant, OrderID: o.ID, Agent: "test", Kind: "test", Message: "late", DedupeKey: "hook-late:" + lot.LotID},
		ledger.Message{TenantID: demoTenant, OrderID: o.ID, Name: "K", Phone: "+910000000001", Body: "late", DedupeKey: "hook-late-msg:" + lot.LotID}); err != nil {
		t.Fatal(err)
	}
	rec.expectOne(t, "MarkLotLate (InTx)", tenantOnly)

	n, err := s.CancelOpenLots(ctx, demoTenant, o.ID, "hook test")
	if err != nil || n != 1 {
		t.Fatalf("CancelOpenLots = %d, %v", n, err)
	}
	rec.expectOne(t, "CancelOpenLots", changes.Change{Tenant: demoTenant, AllSessions: true})

	// A failing InTx write (CAS on a lot that is no longer open) publishes nothing.
	if _, err := s.ReassignLotCAS(ctx, demoTenant, lot.LotCode, 0, lot.KarigarID, "K", "+910000000001", "test", "hook-cas:"+lot.LotID); err == nil {
		t.Fatal("ReassignLotCAS on a closed lot must fail")
	}
	rec.expectNone(t, "ReassignLotCAS closed lot")
}

// A slow or panicking sink must not change what the write returns.
func TestChangeHooks_SinkCannotAffectTheWrite(t *testing.T) {
	ctx := context.Background()
	s := openStore(t)
	sku := fmt.Sprintf("hook-slow-%d", time.Now().UnixNano())
	if _, err := s.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters, reorder_point_meters)
		VALUES ($1, $2, 'Hook Slow Roll', 10.00, 1.00)`, demoTenant, sku); err != nil {
		t.Fatal(err)
	}

	const delay = 150 * time.Millisecond
	var slowCalls int
	s.Changes = changes.SinkFunc(func(context.Context, changes.Change) {
		slowCalls++
		time.Sleep(delay)
	})
	start := time.Now()
	got, err := s.RestockFabric(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 5, IdempotencyKey: "hook-slow-1:" + sku})
	if err != nil || got != 15 {
		t.Fatalf("slow sink: RestockFabric = %v, %v; want 15, nil", got, err)
	}
	if slowCalls != 1 || time.Since(start) < delay {
		t.Fatalf("slow sink: calls=%d elapsed=%v", slowCalls, time.Since(start))
	}

	s.Changes = changes.SinkFunc(func(context.Context, changes.Change) { panic("sink bug") })
	got, err = s.RestockFabric(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 5, IdempotencyKey: "hook-slow-2:" + sku})
	if err != nil || got != 20 {
		t.Fatalf("panicking sink: RestockFabric = %v, %v; want 20, nil", got, err)
	}
	if err := s.RecordEvent(ctx, ledger.Event{TenantID: demoTenant, Agent: "test", Kind: "test", Message: "panic sink",
		DedupeKey: "hook-panic:" + sku}); err != nil {
		t.Fatalf("panicking sink: RecordEvent = %v", err)
	}

	// The committed data is the same as without any sink.
	s.Changes = nil
	var avail float64
	if err := s.Pool.QueryRow(ctx, `SELECT available_meters::float8 FROM fabric_stock WHERE tenant_id = $1 AND sku = $2`,
		demoTenant, sku).Scan(&avail); err != nil || avail != 20 {
		t.Fatalf("available = %v, %v; want 20", avail, err)
	}
}
