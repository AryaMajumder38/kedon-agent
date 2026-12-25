package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/sider/sidertest"
)

// End-to-end against a real Sider binary ($SIDER_BIN) and real Postgres
// ($DATABASE_URL). Skips when either is missing, or when the sider package
// cannot subscribe yet (API skeleton without implementation).

const seededTenant = "11111111-1111-1111-1111-111111111111"

func openIntegrationStore(t *testing.T) *ledger.Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://sutr:sutr@127.0.0.1:5433/sutr?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	st, err := ledger.Open(ctx, dsn)
	if err != nil {
		t.Skipf("postgres unavailable: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func startIntegrationBus(t *testing.T, sv *sidertest.Server) *sider.Bus {
	t.Helper()
	bus, err := sider.New(sider.Options{Addr: sv.Addr, Token: sv.Token, Timeout: 250 * time.Millisecond, Process: "api-test"})
	if err != nil || bus == nil {
		t.Fatalf("sider.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	probe, err := bus.SubscribeTenant(ctx, seededTenant)
	if err != nil || probe == nil {
		_ = bus.Close()
		t.Skipf("sider bus cannot subscribe (not implemented yet?): %v", err)
	}
	probe.Close()
	t.Cleanup(func() { _ = bus.Close() })
	return bus
}

// orchestrationStock returns available_meters of sku in an orchestration frame.
func orchestrationStock(data, sku string) (float64, bool) {
	var snap LiveOrchestrationSnapshot
	if json.Unmarshal([]byte(data), &snap) != nil {
		return 0, false
	}
	for _, s := range snap.Dashboard.Stock {
		if s.SKU == sku {
			return s.Available, true
		}
	}
	return 0, false
}

func waitStock(t *testing.T, c *sseClient, sku string, want float64, d time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := time.After(d)
	for {
		select {
		case m, ok := <-c.frames:
			if !ok {
				t.Fatal("stream ended")
			}
			if m.event != "orchestration" {
				continue
			}
			if got, ok := orchestrationStock(m.data, sku); ok && got == want {
				return time.Since(start)
			}
		case <-deadline:
			t.Fatalf("no orchestration frame with %s available_meters=%v within %v", sku, want, d)
		}
	}
}

func TestLiveSider_EndToEndRestockPushKillRestart(t *testing.T) {
	sv := sidertest.Start(t)
	st := openIntegrationStore(t)
	bus := startIntegrationBus(t, sv)
	st.Changes = bus

	ctx := context.Background()
	sku := fmt.Sprintf("sider-e2e-%d", time.Now().UnixNano())
	if _, err := st.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters)
		VALUES ($1, $2, 'Sider e2e test fabric', 100)`, seededTenant, sku); err != nil {
		t.Fatalf("insert sku: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM agent_events WHERE tenant_id=$1 AND dedupe_key LIKE $2`, seededTenant, "stock-in:"+sku+"%")
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM stock_movements WHERE tenant_id=$1 AND sku=$2`, seededTenant, sku)
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM fabric_stock WHERE tenant_id=$1 AND sku=$2`, seededTenant, sku)
	})

	srv := NewServer(Options{Store: st, Bus: bus})
	srv.live.hub.retry = 200 * time.Millisecond
	ts := httptest.NewServer(srv.Routes())
	hc := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(func() { _ = srv.Close(); hc.CloseIdleConnections(); ts.Close() })

	c := openSSE(t, hc, ts.URL+"/v1/tenants/"+seededTenant+"/live-stream", nil)
	defer c.close()
	if c.status != 200 {
		t.Fatalf("live-stream %d %s", c.status, c.body)
	}
	waitStock(t, c, sku, 100, 3*time.Second)
	fx := &liveFixture{srv: srv}
	fx.waitLive(t, seededTenant, true)

	meters := 100.0
	restock := func(m float64) float64 {
		t.Helper()
		body := fmt.Sprintf(`{"meters": %v, "idempotency_key": "%s-%d"}`, m, sku, time.Now().UnixNano())
		resp, err := hc.Post(ts.URL+"/v1/tenants/"+seededTenant+"/stock/"+sku+"/restock", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out struct {
			Avail float64 `json:"available_meters"`
		}
		if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil {
			t.Fatalf("restock status %d", resp.StatusCode)
		}
		return out.Avail
	}

	// 1. Push: a restock shows up within 1 s.
	meters = restock(7)
	if el := waitStock(t, c, sku, meters, time.Second); el > time.Second {
		t.Fatalf("push took %v", el)
	}

	// 2. Kill Sider: the stream keeps working by polling Postgres.
	sv.Stop()
	fx.waitLive(t, seededTenant, false)
	meters = restock(5)
	waitStock(t, c, sku, meters, 4*time.Second)

	// 3. Restart Sider: push resumes.
	sv.Restart()
	waitFor(t, 15*time.Second, "subscription live again", func() bool {
		ts := fx.signal(seededTenant)
		return ts != nil && ts.live()
	})
	meters = restock(3)
	if el := waitStock(t, c, sku, meters, time.Second); el > time.Second {
		t.Fatalf("push after restart took %v", el)
	}
}

// The cache path and the old path return the same tenant data on real
// Postgres (Sider-backed server, change hints from a real Sider).
func TestLiveSider_CachedEndpointsMatchOldPath(t *testing.T) {
	sv := sidertest.Start(t)
	st := openIntegrationStore(t)
	bus := startIntegrationBus(t, sv)

	oldSrv := httptest.NewServer(NewServer(Options{Store: st}).Routes())
	defer oldSrv.Close()
	srv := NewServer(Options{Store: st, Bus: bus})
	newSrv := httptest.NewServer(srv.Routes())
	defer func() { _ = srv.Close(); newSrv.Close() }()

	for _, p := range []string{"/dashboard", "/live-snapshot"} {
		for _, base := range []string{oldSrv.URL, newSrv.URL} {
			resp, err := http.Get(base + "/v1/tenants/" + seededTenant + p)
			if err != nil {
				t.Fatal(err)
			}
			var m map[string]json.RawMessage
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&m) != nil {
				t.Fatalf("%s%s: %d", base, p, resp.StatusCode)
			}
			resp.Body.Close()
			if p == "/dashboard" && !strings.Contains(string(m["tenant"]), "Aarav Apparel") {
				t.Fatalf("dashboard tenant: %s", m["tenant"])
			}
			if p == "/live-snapshot" {
				for _, k := range []string{"dashboard", "sessions", "tool_executions", "usage", "autonomy_policy", "server_time"} {
					if _, ok := m[k]; !ok {
						t.Fatalf("live-snapshot missing %q", k)
					}
				}
			}
		}
	}
	unknown := "99999999-9999-9999-9999-999999999999"
	resp, err := http.Get(newSrv.URL + "/v1/tenants/" + unknown + "/dashboard")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("unknown tenant dashboard: %d", resp.StatusCode)
	}
}

// The checked builders of the new path read the same data as today's
// builders, and the shared handlers serve it on real Postgres (fake change
// source; no Sider needed).
func TestLiveCheckedBuilders_MatchOldBuildersOnPostgres(t *testing.T) {
	st := openIntegrationStore(t)
	ctx := context.Background()
	srv := NewServer(Options{Store: st})

	// Other packages' tests may write to the seeded tenant concurrently, so a
	// pair of builds may straddle a commit: retry until one pair matches.
	sameEventually := func(what string, pair func() (string, string, bool, error)) {
		t.Helper()
		for i := 0; i < 20; i++ {
			a, b, complete, err := pair()
			if err != nil || !complete {
				t.Fatalf("%s: complete=%v err=%v", what, complete, err)
			}
			if a == b {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("%s differs between old and new builder", what)
	}
	sameEventually("live snapshot", func() (string, string, bool, error) {
		oldLive, err := srv.buildLiveOrchestrationSnapshot(ctx, seededTenant)
		if err != nil {
			return "", "", false, err
		}
		newLive, complete, err := srv.buildLiveSnapshotChecked(ctx, seededTenant)
		return liveSnapshotHash(oldLive), liveSnapshotHash(newLive), complete, err
	})
	sameEventually("fleet snapshot", func() (string, string, bool, error) {
		oldFleet, err := srv.buildFleetSnapshot(ctx, seededTenant)
		if err != nil {
			return "", "", false, err
		}
		newFleet, complete, err := srv.buildFleetSnapshotChecked(ctx, seededTenant)
		return fleetSnapshotHash(oldFleet), fleetSnapshotHash(newFleet), complete, err
	})
	sessions, _ := st.ListAgentSessions(ctx, seededTenant, 1)
	if len(sessions) > 0 {
		wf := sessions[0].WorkflowID
		sameEventually("session bundle", func() (string, string, bool, error) {
			oldB, err := srv.buildSessionBundle(ctx, seededTenant, wf)
			if err != nil {
				return "", "", false, err
			}
			part, complete, err := srv.buildSessionPGChecked(ctx, seededTenant, wf)
			return sessionBundleHash(oldB), sessionBundleHash(part.bundle(nil)), complete, err
		})
	}
	if _, _, err := srv.buildSessionPGChecked(ctx, seededTenant, "agent:does-not-exist"); err != ledger.ErrNotFound {
		t.Fatalf("missing session: %v", err)
	}
	if _, _, err := srv.buildLiveSnapshotChecked(ctx, "99999999-9999-9999-9999-999999999999"); err != ledger.ErrNotFound {
		t.Fatalf("unknown tenant: %v", err)
	}

	// Shared handlers on real data.
	srv.live = newLiveState(srv, newFakeSource(true))
	srv.live.hub.linger = 50 * time.Millisecond
	ts := httptest.NewServer(srv.Routes())
	hc := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(func() { _ = srv.Close(); hc.CloseIdleConnections(); ts.Close() })
	for _, p := range []string{"/live-stream", "/agent-stream"} {
		c := openSSE(t, hc, ts.URL+"/v1/tenants/"+seededTenant+p, nil)
		if c.status != 200 {
			t.Fatalf("%s: %d", p, c.status)
		}
		if m := c.next(t, 3*time.Second); !strings.Contains(m.data, "Aarav Apparel") {
			t.Fatalf("%s frame: %s %.100s", p, m.event, m.data)
		}
		c.close()
	}
	c := openSSE(t, hc, ts.URL+"/v1/tenants/"+seededTenant+"/agent-sessions/agent:does-not-exist/stream", nil)
	if c.status != 404 || !strings.Contains(c.body, "unknown agent session") {
		t.Fatalf("missing session stream: %d %s", c.status, c.body)
	}
	c = openSSE(t, hc, ts.URL+"/v1/tenants/99999999-9999-9999-9999-999999999999/live-stream", nil)
	if c.status != 404 || !strings.Contains(c.body, "unknown tenant") {
		t.Fatalf("unknown tenant stream: %d %s", c.status, c.body)
	}
	resp, err := hc.Get(ts.URL + "/v1/tenants/" + seededTenant + "/dashboard")
	if err != nil {
		t.Fatal(err)
	}
	var d ledger.Dashboard
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&d) != nil || d.Tenant.ID != seededTenant {
		t.Fatalf("dashboard %d", resp.StatusCode)
	}
	resp.Body.Close()
}
