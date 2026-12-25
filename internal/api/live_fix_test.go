package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/sider/sidertest"
)

// Regression tests for the review fixes of the Sider-backed live path.

type countSink struct{ n atomic.Int32 }

func (c *countSink) Changed(context.Context, changes.Change) { c.n.Add(1) }

func (fx *liveFixture) get(t *testing.T, tenant, path string) (int, []byte) {
	t.Helper()
	resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tenant + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

// goLive subscribes tenant (holding a ref until the test ends) and waits
// until its signal is live.
func (fx *liveFixture) goLive(t *testing.T, tenant string) *tenantSignal {
	t.Helper()
	sig, release := fx.srv.live.hub.acquire(tenant)
	t.Cleanup(release)
	fx.waitLive(t, tenant, true)
	return sig
}

func TestWrapChangeSink_SiderOffReturnsNext(t *testing.T) {
	srv := NewServer(Options{})
	cs := &countSink{}
	if got, ok := srv.WrapChangeSink(cs).(*countSink); !ok || got != cs {
		t.Fatal("Bus nil: WrapChangeSink must return next unchanged")
	}
	if srv.WrapChangeSink(nil) != nil {
		t.Fatal("Bus nil: WrapChangeSink(nil) must stay nil")
	}
}

func TestWrapChangeSink_BumpsExistingSignalSynchronously(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	cs := &countSink{}
	sink := fx.srv.WrapChangeSink(cs)

	// No signal yet: nothing is created or subscribed, next still runs.
	sink.Changed(context.Background(), changes.Change{Tenant: tenantA})
	if fx.srv.live.hub.size() != 0 || src.subscribeCalls(tenantA) != 0 || cs.n.Load() != 1 {
		t.Fatalf("size=%d subs=%d next=%d", fx.srv.live.hub.size(), src.subscribeCalls(tenantA), cs.n.Load())
	}

	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.waitFrameContaining(t, marker(tenantA, 0), 2*time.Second)
	fx.waitLive(t, tenantA, true)
	sig := fx.signal(tenantA)
	g := sig.gen()
	fx.data.bump(tenantA)
	// Upper case tenant: the sink uses the TenantKey form.
	sink.Changed(context.Background(), changes.Change{Tenant: strings.ToUpper(tenantA)})
	if sig.gen() <= g {
		t.Fatal("gen not bumped before Changed returned")
	}
	if cs.n.Load() != 2 {
		t.Fatal("next not called")
	}
	// The local change wakes the feed like a received hint (the fake source
	// never sends one).
	c.waitFrameContaining(t, marker(tenantA, 1), time.Second)

	// nil next is fine.
	fx.srv.WrapChangeSink(nil).Changed(context.Background(), changes.Change{Tenant: tenantA})
	if fx.srv.live.hub.size() != 1 {
		t.Fatalf("hub size %d", fx.srv.live.hub.size())
	}
}

// A GET right after the API's own committed write never gets a pre-write
// cache entry (real Postgres; once with a fake source that never delivers
// hints, once with a real Sider).
func TestReadYourWrites_RestockThenDashboard(t *testing.T) {
	st := openIntegrationStore(t)
	ctx := context.Background()
	sku := fmt.Sprintf("ryw-%d", time.Now().UnixNano())
	if _, err := st.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters)
		VALUES ($1, $2, 'read-your-writes test fabric', 100)`, seededTenant, sku); err != nil {
		t.Fatalf("insert sku: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM agent_events WHERE tenant_id=$1 AND dedupe_key LIKE $2`, seededTenant, "stock-in:"+sku+"%")
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM stock_movements WHERE tenant_id=$1 AND sku=$2`, seededTenant, sku)
		_, _ = st.Pool.Exec(context.Background(), `DELETE FROM fabric_stock WHERE tenant_id=$1 AND sku=$2`, seededTenant, sku)
	})

	run := func(t *testing.T, srv *Server, next changes.Sink) {
		st.Changes = srv.WrapChangeSink(next)
		t.Cleanup(func() { st.Changes = nil })
		ts := httptest.NewServer(srv.Routes())
		hc := &http.Client{Transport: &http.Transport{}}
		t.Cleanup(func() { _ = srv.Close(); hc.CloseIdleConnections(); ts.Close() })
		base := ts.URL + "/v1/tenants/" + seededTenant
		dashStock := func() float64 {
			t.Helper()
			resp, err := hc.Get(base + "/dashboard")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var d ledger.Dashboard
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&d) != nil {
				t.Fatalf("dashboard %d", resp.StatusCode)
			}
			for _, s := range d.Stock {
				if s.SKU == sku {
					return s.Available
				}
			}
			t.Fatalf("sku %s not on dashboard", sku)
			return 0
		}
		dashStock()
		(&liveFixture{srv: srv}).waitLive(t, seededTenant, true)
		for i := 0; i < 15; i++ {
			dashStock() // fills the cache
			body := fmt.Sprintf(`{"meters": 1, "idempotency_key": "%s-%d"}`, sku, time.Now().UnixNano())
			resp, err := hc.Post(base+"/stock/"+sku+"/restock", "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			var out struct {
				Avail float64 `json:"available_meters"`
			}
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil {
				t.Fatalf("restock %d", resp.StatusCode)
			}
			resp.Body.Close()
			if got := dashStock(); got != out.Avail {
				t.Fatalf("iteration %d: GET right after restock saw %v, committed %v", i, got, out.Avail)
			}
		}
	}

	t.Run("fake-source", func(t *testing.T) {
		srv := NewServer(Options{Store: st})
		srv.live = newLiveState(srv, newFakeSource(true))
		run(t, srv, nil)
	})
	t.Run("sider", func(t *testing.T) {
		sv := sidertest.Start(t)
		bus := startIntegrationBus(t, sv)
		srv := NewServer(Options{Store: st, Bus: bus})
		run(t, srv, bus)
	})
}

// Gens never go below an old cache entry's gen when a tenant's signal
// lingers out and is created again, so the cache keeps working.
func TestHub_GenMonotonicAcrossSignalIncarnations(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	func() {
		sig, release := fx.srv.live.hub.acquire(tenantA)
		defer release()
		fx.waitLive(t, tenantA, true)
		g0 := sig.gen()
		for i := 0; i < 5; i++ {
			src.change(tenantA)
		}
		waitFor(t, time.Second, "5 changes", func() bool { return sig.gen() >= g0+5 })
		if code, _ := fx.get(t, tenantA, "/live-snapshot"); code != 200 {
			t.Fatalf("live-snapshot %d", code)
		}
	}()
	old, ok := fx.srv.live.cache.get(tenantA)
	if !ok {
		t.Fatal("no cache entry")
	}
	waitFor(t, 2*time.Second, "linger expiry", func() bool { return fx.srv.live.hub.size() == 0 })

	sig := fx.goLive(t, tenantA)
	if sig.gen() <= old.gen {
		t.Fatalf("new signal gen %d <= old entry gen %d", sig.gen(), old.gen)
	}
	n := fx.data.builds(tenantA)
	for i := 0; i < 3; i++ {
		fx.get(t, tenantA, "/live-snapshot")
	}
	if got := fx.data.builds(tenantA); got != n+1 {
		t.Fatalf("cache off after re-creation: builds %d -> %d", n, got)
	}
}

// On EventResync the gen moves before the signal reports live, so a reader
// that sees live also sees the new gen.
func TestHub_ResyncBumpsGenBeforeLive(t *testing.T) {
	src := newFakeSource(false)
	h := newHub(src, 0)
	defer h.close()
	var bad atomic.Bool
	var g0 atomic.Uint64
	checked := make(chan struct{}, 1)
	h.resyncHook = func(ts *tenantSignal) {
		if ts.live() && ts.gen() == g0.Load() {
			bad.Store(true)
		}
		checked <- struct{}{}
	}
	sig, release := h.acquire(tenantA)
	defer release()
	waitFor(t, time.Second, "subscribed", func() bool { return src.openSubs() == 1 })
	g0.Store(sig.gen())
	src.emit(tenantA, sider.Event{Kind: sider.EventResync})
	select {
	case <-checked:
	case <-time.After(time.Second):
		t.Fatal("resync not handled")
	}
	waitFor(t, time.Second, "live", sig.live)
	if bad.Load() {
		t.Fatal("signal reported live under the pre-resync gen")
	}
}

// An unknown tenant does not keep a subscription for the linger.
func TestHub_UnknownTenantStopsWithoutLinger(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.srv.live.hub.linger = time.Hour
	fx.data.errs[tenantA] = ledger.ErrNotFound

	// SSE: the feed's first build fails with ErrNotFound.
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	if c.status != 404 {
		t.Fatalf("stream %d", c.status)
	}
	waitFor(t, time.Second, "unknown tenant dropped (stream)", func() bool { return fx.srv.live.hub.size() == 0 && src.openSubs() == 0 })

	// Old-path 404 (signal not live yet).
	if code, _ := fx.get(t, tenantA, "/live-snapshot"); code != 404 {
		t.Fatalf("live-snapshot %d", code)
	}
	waitFor(t, time.Second, "unknown tenant dropped (old path)", func() bool { return fx.srv.live.hub.size() == 0 && src.openSubs() == 0 })

	// Cache-path build fails with ErrNotFound while another ref is held: the
	// last release stops the signal at once.
	sig, release := fx.srv.live.hub.acquire(tenantA)
	waitFor(t, time.Second, "live", sig.live)
	if code, _ := fx.get(t, tenantA, "/live-snapshot"); code != 404 {
		t.Fatalf("live-snapshot %d", code)
	}
	if fx.srv.live.hub.size() != 1 {
		t.Fatal("stopped while a ref was held")
	}
	release()
	waitFor(t, time.Second, "unknown tenant dropped (cache path)", func() bool { return fx.srv.live.hub.size() == 0 && src.openSubs() == 0 })

	// A known tenant still lingers.
	c = openSSE(t, fx.hc, liveURL(fx, tenantB), nil)
	c.next(t, 2*time.Second)
	c.close()
	time.Sleep(100 * time.Millisecond)
	if fx.srv.live.hub.size() != 1 || src.openSubs() != 1 {
		t.Fatalf("known tenant: size=%d subs=%d", fx.srv.live.hub.size(), src.openSubs())
	}
}

// Past the hub cap a tenant gets a never-live signal without a subscription.
func TestHub_CapReturnsNeverLiveSignal(t *testing.T) {
	src := newFakeSource(true)
	h := newHub(src, time.Hour)
	defer h.close()
	h.max = 2
	a, ra := h.acquire(tenantA)
	defer ra()
	b, rb := h.acquire(tenantB)
	defer rb()
	waitFor(t, time.Second, "live", func() bool { return a.live() && b.live() })
	const tenantC = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	c, rc := h.acquire(tenantC)
	time.Sleep(100 * time.Millisecond)
	if c.live() || src.subscribeCalls(tenantC) != 0 || h.size() != 2 {
		t.Fatalf("over cap: live=%v subs=%d size=%d", c.live(), src.subscribeCalls(tenantC), h.size())
	}
	cancel := c.listen(func(changes.Change, bool) {})
	cancel()
	rc()
	rc()
	// Existing tenants are unaffected.
	a2, ra2 := h.acquire(tenantA)
	defer ra2()
	if a2 != a || !a2.live() {
		t.Fatal("existing tenant lost its signal")
	}
	if newHub(src, 0).max != defaultHubMaxTenants || defaultHubMaxTenants != 1024 {
		t.Fatal("default cap")
	}
}

// With the bus command side unhealthy the signal is not live: the cache is
// bypassed, nothing is stored, and feeds poll at the old interval. When it
// is healthy again, entries from before are not served.
func TestLive_UnhealthyBusIsNotLive(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.pollLive = 100 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	sig := fx.goLive(t, tenantA)

	if code, _ := fx.get(t, tenantA, "/live-snapshot"); code != 200 {
		t.Fatalf("live-snapshot %d", code)
	}
	before, ok := fx.srv.live.cache.get(tenantA)
	if !ok {
		t.Fatal("no cache entry while live")
	}

	src.unhealthy.Store(true)
	if sig.live() {
		t.Fatal("live with an unhealthy bus")
	}
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.data.bump(tenantA) // no hint: only polling can pick this up
	c.waitFrameContaining(t, marker(tenantA, 1), 2*time.Second)
	if e, _ := fx.srv.live.cache.get(tenantA); e.at != before.at {
		t.Fatal("cache entry stored while not live")
	}
	// /live-snapshot uses the old path (no Store here: 404) and builds nothing.
	c.close()
	time.Sleep(50 * time.Millisecond)
	n := fx.data.builds(tenantA)
	if code, _ := fx.get(t, tenantA, "/live-snapshot"); code != 404 || fx.data.builds(tenantA) != n {
		t.Fatalf("not live: code=%d builds %d -> %d", code, n, fx.data.builds(tenantA))
	}

	src.unhealthy.Store(false)
	if !sig.live() {
		t.Fatal("not live after the bus recovered")
	}
	if sig.gen() == before.gen {
		t.Fatal("gen did not move across the unhealthy period")
	}
	_, b := fx.get(t, tenantA, "/live-snapshot")
	if !strings.Contains(string(b), marker(tenantA, 1)) {
		t.Fatalf("entry from before the unhealthy period served: %.200s", b)
	}
}

// With Sider down /dashboard runs the old handler only (Store.Dashboard), not
// the live builder.
func TestDashboard_NotLiveUsesOldPathOnly(t *testing.T) {
	st := openIntegrationStore(t)
	srv := NewServer(Options{Store: st})
	src := newFakeSource(false)
	src.err = errors.New("down")
	srv.live = newLiveState(srv, src)
	var liveBuilds atomic.Int32
	orig := srv.live.b.live
	srv.live.b.live = func(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, bool, error) {
		liveBuilds.Add(1)
		return orig(ctx, tenant)
	}
	ts := httptest.NewServer(srv.Routes())
	defer func() { _ = srv.Close(); ts.Close() }()
	for _, p := range []string{"/dashboard", "/live-snapshot"} {
		for i := 0; i < 3; i++ {
			resp, err := http.Get(ts.URL + "/v1/tenants/" + seededTenant + p)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 || !strings.Contains(string(b), "Aarav Apparel") {
				t.Fatalf("%s: %d %.200s", p, resp.StatusCode, b)
			}
		}
	}
	if n := liveBuilds.Load(); n != 0 {
		t.Fatalf("live builder ran %d times while Sider was down", n)
	}
}

// Review round 2: an unknown tenant on the session stream must not keep its
// subscription for the linger either; a watched tenant with a bad session id
// keeps its signal.
func TestHub_UnknownTenantSessionStreamStopsWithoutLinger(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.srv.live.hub.linger = time.Hour
	wf := "agent:" + tenantA + ":ops:missing"
	fx.data.errs[tenantA+"|"+wf] = ledger.ErrNotFound
	c := openSSE(t, fx.hc, fx.ts.URL+"/v1/tenants/"+tenantA+"/agent-sessions/"+wf+"/stream", nil)
	if c.status != 404 {
		t.Fatalf("stream %d", c.status)
	}
	waitFor(t, time.Second, "unknown tenant dropped (session stream)", func() bool { return fx.srv.live.hub.size() == 0 && src.openSubs() == 0 })

	// Tenant B is watched (built once); a bad session id must not drop it.
	live := openSSE(t, fx.hc, liveURL(fx, tenantB), nil)
	live.next(t, 2*time.Second)
	defer live.close()
	wfB := "agent:" + tenantB + ":ops:missing"
	fx.data.errs[tenantB+"|"+wfB] = ledger.ErrNotFound
	bad := openSSE(t, fx.hc, fx.ts.URL+"/v1/tenants/"+tenantB+"/agent-sessions/"+wfB+"/stream", nil)
	if bad.status != 404 {
		t.Fatalf("bad session %d", bad.status)
	}
	time.Sleep(100 * time.Millisecond)
	if fx.srv.live.hub.size() != 1 || src.openSubs() != 1 {
		t.Fatalf("watched tenant lost its signal: size=%d subs=%d", fx.srv.live.hub.size(), src.openSubs())
	}
}

// Review rounds 2-3: a stream request that arrives after Close (the shutdown
// hook) must neither fall back to the old loop, which would hold Shutdown,
// nor answer non-200, which makes EventSource stop reconnecting for good:
// the connection is dropped so the browser retries.
func TestLive_StreamAfterCloseAbortsConnection(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	_ = fx.srv.Close()
	for _, p := range []string{"/live-stream", "/agent-stream", "/agent-sessions/agent:x/stream"} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fx.ts.URL+"/v1/tenants/"+tenantA+p, nil)
		resp, err := fx.hc.Do(req)
		if err == nil {
			resp.Body.Close()
			cancel()
			t.Fatalf("%s after Close: got status %d, want the connection dropped", p, resp.StatusCode)
		}
		if ctx.Err() != nil {
			cancel()
			t.Fatalf("%s after Close: request hung until timeout", p)
		}
		cancel()
	}
}

// Review round 5: while live, a woken rebuild that fails must be retried at
// the old poll interval, not only at the safety timer (here 1 h).
func TestLive_FailedWokenBuildRetriesAtPollInterval(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.waitLive(t, tenantA, true)

	fx.data.mu.Lock()
	fx.data.errs[tenantA] = errors.New("transient")
	fx.data.mu.Unlock()
	fx.data.bump(tenantA)
	src.change(tenantA) // the woken build fails; the hint is used up
	waitFor(t, time.Second, "failed build", func() bool { return fx.data.builds(tenantA) >= 2 })
	fx.data.mu.Lock()
	delete(fx.data.errs, tenantA)
	fx.data.mu.Unlock()
	c.waitFrameContaining(t, marker(tenantA, 1), 3*time.Second) // poll is 1.2 s
}

// fleetWaitsForCtx makes the fleet builder block until its context ends and
// signals when it started.
func fleetWaitsForCtx(fx *liveFixture) chan struct{} {
	started := make(chan struct{}, 16)
	fx.srv.live.b.fleet = func(ctx context.Context, tenant string) (FleetStreamSnapshot, bool, error) {
		started <- struct{}{}
		<-ctx.Done()
		return FleetStreamSnapshot{}, false, ctx.Err()
	}
	return started
}

// Review round 6: Close during a fleet/session first build (whose builder
// uses the feed context) must drop the connection, not answer 500.
func TestLive_CloseDuringFirstFleetBuildAborts(t *testing.T) {
	for i := 0; i < 20; i++ {
		src := newFakeSource(true)
		fx := newLiveFixture(t, Options{}, src, testLiveConfig())
		started := fleetWaitsForCtx(fx)
		type res struct {
			status int
			err    error
		}
		done := make(chan res, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodGet, fx.ts.URL+"/v1/tenants/"+tenantA+"/agent-stream", nil)
			resp, err := fx.hc.Do(req)
			if err != nil {
				done <- res{err: err}
				return
			}
			resp.Body.Close()
			done <- res{status: resp.StatusCode}
		}()
		<-started
		_ = fx.srv.Close()
		select {
		case r := <-done:
			if r.err == nil {
				t.Fatalf("run %d: got HTTP %d, want the connection dropped", i, r.status)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("run %d: request hung", i)
		}
	}
}

// Review round 6: a tenant whose first read fails for a reason other than
// ErrNotFound (here the client gave up mid-build) must not keep its
// subscription for the linger.
func TestHub_AbandonedFirstReadStopsWithoutLinger(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.srv.live.hub.linger = time.Hour
	started := fleetWaitsForCtx(fx)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fx.ts.URL+"/v1/tenants/"+tenantA+"/agent-stream", nil)
		if resp, err := fx.hc.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-started
	cancel()
	waitFor(t, 2*time.Second, "abandoned tenant dropped", func() bool {
		return fx.srv.live.feedCount() == 0 && fx.srv.live.hub.size() == 0 && src.openSubs() == 0
	})
}
