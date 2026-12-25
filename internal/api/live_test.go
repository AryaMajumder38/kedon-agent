package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

func liveURL(fx *liveFixture, tenant string) string {
	return fx.ts.URL + "/v1/tenants/" + tenant + "/live-stream"
}

// settle waits until a feed has stopped building (resync-triggered builds
// after subscribing are done) and returns the build count.
func settle(t *testing.T, count func() int) int {
	t.Helper()
	last := count()
	for i := 0; i < 100; i++ {
		time.Sleep(400 * time.Millisecond)
		n := count()
		if n == last {
			return n
		}
		last = n
	}
	t.Fatal("feed never settled")
	return 0
}

func TestLiveSiderOff_OldPathsOnly(t *testing.T) {
	srv := NewServer(Options{})
	if srv.live != nil || srv.limiter != nil {
		t.Fatal("Bus nil must not create a live hub, feeds or limiter")
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	var nilSrv *Server
	if err := nilSrv.Close(); err != nil {
		t.Fatal(err)
	}
	// Old path with no Store: live builder returns ErrNotFound -> 404.
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()
	for _, p := range []string{"/live-snapshot", "/live-stream"} {
		resp, err := http.Get(ts.URL + "/v1/tenants/" + tenantA + p)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 404 || !strings.Contains(string(b), "unknown tenant") {
			t.Fatalf("%s: %d %s", p, resp.StatusCode, b)
		}
	}
	if srv.live != nil {
		t.Fatal("live state appeared")
	}
}

func TestLiveSiderOn_NewServerWiresBus(t *testing.T) {
	bus, err := sider.New(sider.Options{Addr: "127.0.0.1:1", Timeout: 50 * time.Millisecond})
	if err != nil || bus == nil {
		t.Fatalf("sider.New: %v", err)
	}
	defer bus.Close()
	srv := NewServer(Options{Bus: bus, RateLLMPerMin: 3})
	if srv.live == nil || srv.limiter == nil || srv.Bus != bus || srv.RateLLMPerMin != 3 {
		t.Fatal("Bus set must enable live state and limiter")
	}
	_ = srv.Close()
	_ = srv.Close() // idempotent
}

func TestLiveDefaults_MatchOldIntervals(t *testing.T) {
	c := defaultLiveConfig()
	if c.pollLive != 1200*time.Millisecond || c.pollFleet != 1500*time.Millisecond || c.pollSession != time.Second ||
		c.heartbeat != 15*time.Second || c.safety != 5*time.Second || c.debounce != 50*time.Millisecond ||
		c.minGap != 250*time.Millisecond || c.cacheTTL != 2*time.Second || c.sessionQuery != time.Second {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if defaultHubLinger != 60*time.Second {
		t.Fatal("linger")
	}
}

func TestLiveFeed_TwentyClientsShareOneBuildPerChange(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	var clients []*sseClient
	for i := 0; i < 20; i++ {
		c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
		if c.status != 200 {
			t.Fatalf("status %d %s", c.status, c.body)
		}
		clients = append(clients, c)
	}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	for _, c := range clients {
		if m := c.next(t, 2*time.Second); m.event != "orchestration" || !strings.Contains(m.data, marker(tenantA, 0)) {
			t.Fatalf("first frame: %s %.100s", m.event, m.data)
		}
	}
	if fx.srv.live.feedCount() != 1 || src.subscribeCalls(tenantA) != 1 {
		t.Fatalf("feeds=%d subscribes=%d, want 1/1", fx.srv.live.feedCount(), src.subscribeCalls(tenantA))
	}
	fx.waitLive(t, tenantA, true)
	base := settle(t, func() int { return fx.data.builds(tenantA) })
	if base > 2 { // first build + at most one resync rebuild
		t.Fatalf("20 clients caused %d builds", base)
	}

	for round := 1; round <= 3; round++ {
		fx.data.bump(tenantA)
		src.change(tenantA)
		for _, c := range clients {
			c.waitFrameContaining(t, marker(tenantA, round), time.Second)
		}
		got := settle(t, func() int { return fx.data.builds(tenantA) })
		if got != base+round {
			t.Fatalf("round %d: builds=%d, want %d (one per change, not per client)", round, got, base+round)
		}
	}
}

func TestLiveFeed_PushWithin300msAndNoRebuildWithoutChange(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.waitLive(t, tenantA, true)
	base := settle(t, func() int { return fx.data.builds(tenantA) })

	// No change: no rebuild (safety interval is an hour here) and no frame.
	c.none(t, 1500*time.Millisecond)
	if n := fx.data.builds(tenantA); n != base {
		t.Fatalf("rebuilt without a change: %d -> %d", base, n)
	}

	fx.data.bump(tenantA)
	start := time.Now()
	src.change(tenantA)
	c.waitFrameContaining(t, marker(tenantA, 1), time.Second)
	if el := time.Since(start); el > 300*time.Millisecond {
		t.Fatalf("push took %v, want <= 300ms", el)
	}

	// A burst of changes is debounced/coalesced into few builds.
	before := settle(t, func() int { return fx.data.builds(tenantA) })
	for i := 0; i < 50; i++ {
		src.change(tenantA)
	}
	after := settle(t, func() int { return fx.data.builds(tenantA) })
	if after-before > 2 {
		t.Fatalf("50 changes in a burst caused %d builds", after-before)
	}
}

func TestLiveFeed_SafetyTimerWhileLive(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.safety = 300 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.waitLive(t, tenantA, true)
	time.Sleep(200 * time.Millisecond)
	n0 := fx.data.builds(tenantA)
	// A missed hint is picked up by the safety rebuild.
	fx.data.bump(tenantA)
	c.waitFrameContaining(t, marker(tenantA, 1), 2*time.Second)
	if fx.data.builds(tenantA) <= n0 {
		t.Fatal("no safety rebuild")
	}
}

func TestLiveFeed_DownPollsAtOldIntervalResyncRebuilds(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.pollLive = 150 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.waitLive(t, tenantA, true)
	settle(t, func() int { return fx.data.builds(tenantA) })

	src.emit(tenantA, sider.Event{Kind: sider.EventDown})
	fx.waitLive(t, tenantA, false)
	n0 := fx.data.builds(tenantA)
	time.Sleep(1050 * time.Millisecond)
	polled := fx.data.builds(tenantA) - n0
	if polled < 4 || polled > 9 { // ~7 at 150ms
		t.Fatalf("down: %d builds in ~1s, want polling at the 150ms interval", polled)
	}
	// Polling still delivers data changes without hints.
	fx.data.bump(tenantA)
	c.waitFrameContaining(t, marker(tenantA, 1), time.Second)

	// Resync: immediate rebuild, then polling stops.
	fx.data.bump(tenantA)
	start := time.Now()
	src.emit(tenantA, sider.Event{Kind: sider.EventResync})
	c.waitFrameContaining(t, marker(tenantA, 2), time.Second)
	if el := time.Since(start); el > 300*time.Millisecond {
		t.Fatalf("resync rebuild took %v", el)
	}
	n1 := settle(t, func() int { return fx.data.builds(tenantA) })
	time.Sleep(600 * time.Millisecond)
	if n := fx.data.builds(tenantA); n != n1 {
		t.Fatalf("still polling after resync: %d -> %d", n1, n)
	}
}

func TestLiveFeed_SubscribeErrorPollsLikeToday(t *testing.T) {
	src := newFakeSource(false)
	src.err = errors.New("sider down")
	cfg := testLiveConfig()
	cfg.pollLive = 100 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	fx.data.bump(tenantA)
	c.waitFrameContaining(t, marker(tenantA, 1), time.Second)
	if fx.signal(tenantA).live() {
		t.Fatal("must not be live")
	}
}

func TestLiveFeed_UsageDayDoesNotCauseFrames(t *testing.T) {
	// The fake builder returns usage.day = time.Now() like GetDailyUsage
	// without a row; polling must not turn that into a frame per tick.
	src := newFakeSource(false)
	src.err = errors.New("off")
	cfg := testLiveConfig()
	cfg.pollLive = 50 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer c.close()
	c.next(t, 2*time.Second)
	c.none(t, 600*time.Millisecond)
	if fx.data.builds(tenantA) < 5 {
		t.Fatal("expected polling builds")
	}
}

func TestLiveFeed_TenantIsolation(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	a := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	defer a.close()
	b := openSSE(t, fx.hc, liveURL(fx, tenantB), nil)
	defer b.close()
	if m := a.next(t, 2*time.Second); !strings.Contains(m.data, marker(tenantA, 0)) || strings.Contains(m.data, tenantB) {
		t.Fatalf("A frame: %.200s", m.data)
	}
	if m := b.next(t, 2*time.Second); !strings.Contains(m.data, marker(tenantB, 0)) || strings.Contains(m.data, tenantA) {
		t.Fatalf("B frame: %.200s", m.data)
	}
	fx.waitLive(t, tenantA, true)
	fx.waitLive(t, tenantB, true)
	baseA := settle(t, func() int { return fx.data.builds(tenantA) })
	settle(t, func() int { return fx.data.builds(tenantB) })

	for i := 1; i <= 3; i++ {
		fx.data.bump(tenantB)
		src.change(tenantB)
		b.waitFrameContaining(t, marker(tenantB, i), time.Second)
	}
	// A hint carrying another tenant on A's channel is ignored too.
	src.emit(tenantA, sider.Event{Kind: sider.EventChange, Change: changes.Change{Tenant: tenantB}})
	a.none(t, 500*time.Millisecond)
	if n := fx.data.builds(tenantA); n != baseA {
		t.Fatalf("B's changes woke A's feed: %d -> %d", baseA, n)
	}

	// Read cache entries are per tenant.
	for _, tn := range []string{tenantA, tenantB} {
		resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tn + "/live-snapshot")
		if err != nil {
			t.Fatal(err)
		}
		var snap LiveOrchestrationSnapshot
		_ = json.NewDecoder(resp.Body).Decode(&snap)
		resp.Body.Close()
		if snap.Dashboard.Tenant.ID != tn {
			t.Fatalf("snapshot for %s carried %s", tn, snap.Dashboard.Tenant.ID)
		}
	}
	if e, ok := fx.srv.live.cache.get(tenantA); !ok || e.snap.Dashboard.Tenant.ID != tenantA {
		t.Fatal("cache entry A")
	}
	if e, ok := fx.srv.live.cache.get(tenantB); !ok || e.snap.Dashboard.Tenant.ID != tenantB {
		t.Fatal("cache entry B")
	}
}

func TestLive_CrossTenantTokenRejectedBeforeAnything(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{AuthTokens: map[string]AuthPrincipal{"tok-a": {TenantID: tenantA, Role: "owner"}}},
		src, testLiveConfig())
	hdr := map[string]string{"Authorization": "Bearer tok-a"}
	for _, p := range []string{"/live-stream", "/agent-stream", "/agent-sessions/agent:x/stream", "/live-snapshot", "/dashboard"} {
		c := openSSE(t, fx.hc, fx.ts.URL+"/v1/tenants/"+tenantB+p, hdr)
		if c.status != 403 {
			t.Fatalf("%s: status %d, want 403", p, c.status)
		}
		c = openSSE(t, fx.hc, fx.ts.URL+"/v1/tenants/"+tenantB+p, nil)
		if c.status != 401 {
			t.Fatalf("%s without token: status %d, want 401", p, c.status)
		}
	}
	if src.subscribeCalls(tenantB) != 0 || fx.data.builds(tenantB) != 0 || fx.data.fleet(tenantB) != 0 ||
		fx.srv.live.feedCount() != 0 || fx.srv.live.cache.size() != 0 {
		t.Fatal("a rejected request touched the hub, a feed, a builder or the cache")
	}
	// The right token works.
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), hdr)
	defer c.close()
	if c.status != 200 {
		t.Fatalf("own tenant: %d", c.status)
	}
	c.next(t, 2*time.Second)
}

func TestLiveFeed_FirstBuildErrorsMatchOldStatusCodes(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.data.errs[tenantA] = ledger.ErrNotFound
	fx.data.errs[tenantB] = errors.New("db down")
	fx.data.errs[tenantA+"|agent:missing"] = ledger.ErrNotFound
	cases := []struct {
		url, body string
		code      int
	}{
		{"/v1/tenants/" + tenantA + "/live-stream", "unknown tenant", 404},
		{"/v1/tenants/" + tenantB + "/live-stream", "failed to open live orchestration stream", 500},
		{"/v1/tenants/" + tenantA + "/agent-stream", "unknown tenant", 404},
		{"/v1/tenants/" + tenantB + "/agent-stream", "failed to open fleet stream", 500},
		{"/v1/tenants/" + tenantA + "/agent-sessions/agent:missing/stream", "unknown agent session", 404},
	}
	for _, tc := range cases {
		c := openSSE(t, fx.hc, fx.ts.URL+tc.url, nil)
		if c.status != tc.code || !strings.Contains(c.body, tc.body) {
			t.Fatalf("%s: %d %q", tc.url, c.status, c.body)
		}
	}
	waitFor(t, 2*time.Second, "failed feeds removed", func() bool { return fx.srv.live.feedCount() == 0 })
	// A later viewer gets a fresh build, not the stale error.
	delete(fx.data.errs, tenantB)
	c := openSSE(t, fx.hc, liveURL(fx, tenantB), nil)
	defer c.close()
	if c.status != 200 {
		t.Fatalf("recovered tenant: %d %s", c.status, c.body)
	}
	c.next(t, 2*time.Second)
}

func TestFleetFeed_PushAndShare(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	url := fx.ts.URL + "/v1/tenants/" + tenantA + "/agent-stream"
	c1 := openSSE(t, fx.hc, url, nil)
	defer c1.close()
	c2 := openSSE(t, fx.hc, url, nil)
	defer c2.close()
	for _, c := range []*sseClient{c1, c2} {
		if m := c.next(t, 2*time.Second); m.event != "fleet" {
			t.Fatalf("event %q", m.event)
		}
	}
	fx.waitLive(t, tenantA, true)
	base := settle(t, func() int { return fx.data.fleet(tenantA) })
	fx.data.bump(tenantA)
	src.change(tenantA)
	c1.waitFrameContaining(t, marker(tenantA, 1), time.Second)
	c2.waitFrameContaining(t, marker(tenantA, 1), time.Second)
	if n := settle(t, func() int { return fx.data.fleet(tenantA) }); n != base+1 {
		t.Fatalf("fleet builds %d, want %d", n, base+1)
	}
}

func TestSessionFeed_TouchesAndTemporalRequery(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.sessionQuery = 100 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	wf := "agent:" + tenantA + ":ops:1"
	c := openSSE(t, fx.hc, fx.ts.URL+"/v1/tenants/"+tenantA+"/agent-sessions/"+wf+"/stream", nil)
	defer c.close()
	if m := c.next(t, 2*time.Second); m.event != "snapshot" || !strings.Contains(m.data, wf) {
		t.Fatalf("first: %s %.200s", m.event, m.data)
	}
	fx.waitLive(t, tenantA, true)
	base := settle(t, func() int { return fx.data.pg(tenantA, wf) })

	// A change for another session does not rebuild the Postgres part.
	src.change(tenantA, "agent:"+tenantA+":ops:other")
	time.Sleep(400 * time.Millisecond)
	if n := fx.data.pg(tenantA, wf); n != base {
		t.Fatalf("unrelated session change rebuilt: %d -> %d", base, n)
	}
	// A change touching it does.
	fx.data.bump(tenantA)
	src.change(tenantA, wf)
	c.waitFrameContaining(t, marker(tenantA, 1), time.Second)
	// Temporal state is re-queried on its own interval without commits.
	fx.data.mu.Lock()
	q0 := fx.data.liveQueries
	fx.data.liveTurn = 7
	fx.data.mu.Unlock()
	c.waitFrameContaining(t, `"turn":7`, time.Second)
	time.Sleep(350 * time.Millisecond)
	fx.data.mu.Lock()
	q1 := fx.data.liveQueries
	fx.data.mu.Unlock()
	if q1-q0 < 3 {
		t.Fatalf("temporal re-queried %d times", q1-q0)
	}
	if n := fx.data.pg(tenantA, wf); n != base+1 {
		t.Fatalf("pg builds %d, want %d", n, base+1)
	}
}

func TestReadCache_ServesOnlyLiveCurrentComplete(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.cacheTTL = 300 * time.Millisecond
	fx := newLiveFixture(t, Options{}, src, cfg)
	get := func(path string) (int, []byte) { return fx.get(t, tenantA, path) }
	fx.goLive(t, tenantA)
	code, b := get("/live-snapshot") // first build under the live gen
	if code != 200 || !strings.Contains(string(b), marker(tenantA, 0)) {
		t.Fatalf("%d %s", code, b)
	}
	n := fx.data.builds(tenantA)
	for i := 0; i < 5; i++ {
		get("/live-snapshot")
		code, b = get("/dashboard")
		var d ledger.Dashboard
		if code != 200 || json.Unmarshal(b, &d) != nil || d.Tenant.ID != tenantA {
			t.Fatalf("dashboard %d %s", code, b)
		}
	}
	if got := fx.data.builds(tenantA); got != n {
		t.Fatalf("cache not used: builds %d -> %d", n, got)
	}
	// Expired by age.
	time.Sleep(350 * time.Millisecond)
	get("/live-snapshot")
	if got := fx.data.builds(tenantA); got != n+1 {
		t.Fatalf("expired entry served: builds %d", got)
	}
	// A change invalidates.
	fx.data.bump(tenantA)
	src.change(tenantA)
	waitFor(t, time.Second, "gen bump", func() bool { e, _ := fx.srv.live.cache.get(tenantA); return fx.signal(tenantA).gen() != e.gen })
	_, b = get("/live-snapshot")
	if !strings.Contains(string(b), marker(tenantA, 1)) {
		t.Fatalf("stale after change: %s", b)
	}
	// Incomplete results are served but never cached.
	fx.data.mu.Lock()
	fx.data.incomplete = true
	fx.data.mu.Unlock()
	fx.data.bump(tenantA)
	src.change(tenantA)
	time.Sleep(50 * time.Millisecond)
	n = fx.data.builds(tenantA)
	get("/live-snapshot")
	get("/live-snapshot")
	if got := fx.data.builds(tenantA); got != n+2 {
		t.Fatalf("incomplete snapshot was cached: builds %d -> %d", n, got)
	}
}

// Not live (Sider down): the old handler runs, the cache path builds nothing.
func TestReadCache_NotLiveUsesOldPath(t *testing.T) {
	src := newFakeSource(false)
	src.err = errors.New("down")
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	for i := 0; i < 3; i++ {
		// Old path with no Store answers 404 "unknown tenant".
		if code, b := fx.get(t, tenantA, "/live-snapshot"); code != 404 || !strings.Contains(string(b), "unknown tenant") {
			t.Fatalf("%d %s", code, b)
		}
	}
	if n := fx.data.builds(tenantA); n != 0 {
		t.Fatalf("builds=%d, want 0 (old path while not live)", n)
	}
}

func TestReadCache_ChangeDuringBuildIsNeverServed(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	// Subscribe and go live first.
	fx.goLive(t, tenantA)
	fx.get(t, tenantA, "/live-snapshot")
	// Make sure no current entry exists, so the next request must build.
	src.change(tenantA)
	waitFor(t, time.Second, "gen past cached entry", func() bool {
		e, _ := fx.srv.live.cache.get(tenantA)
		return fx.signal(tenantA).gen() > e.gen
	})

	block, started := make(chan struct{}), make(chan struct{})
	fx.data.mu.Lock()
	fx.data.block, fx.data.started = block, started
	fx.data.mu.Unlock()
	n0 := fx.data.builds(tenantA)
	gen0 := fx.signal(tenantA).gen()

	type res struct{ body string }
	out := make(chan res, 1)
	go func() {
		resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tenantA + "/live-snapshot")
		if err != nil {
			out <- res{}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		out <- res{string(b)}
	}()
	select { // the build has "read" version 0 from Postgres
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not build: a stale cache entry was served")
	}
	fx.data.bump(tenantA)
	src.change(tenantA) // committed during the build
	waitFor(t, time.Second, "gen bump", func() bool { return fx.signal(tenantA).gen() > gen0 })
	close(block)
	r := <-out
	if !strings.Contains(r.body, marker(tenantA, 0)) {
		t.Fatalf("first response: %.200s", r.body)
	}
	// The entry stored under the old gen must not be served.
	resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tenantA + "/live-snapshot")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), marker(tenantA, 1)) {
		t.Fatalf("stale cache entry served after a change during the build: %.200s", b)
	}
	if n := fx.data.builds(tenantA); n != n0+2 {
		t.Fatalf("builds %d, want %d", n, n0+2)
	}
}

func TestReadCache_ErrorFallsBackToOldPath(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.goLive(t, tenantA)
	fx.data.errs[tenantA] = errors.New("boom")
	resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tenantA + "/live-snapshot")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	// Old path with no Store answers 404 "unknown tenant".
	if resp.StatusCode != 404 || !strings.Contains(string(b), "unknown tenant") {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func TestReadCache_SingleflightConcurrentRequests(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	fx.goLive(t, tenantA) // no cache entry yet: concurrent requests share one build
	block, started := make(chan struct{}), make(chan struct{})
	fx.data.block, fx.data.started = block, started
	var wg sync.WaitGroup
	go func() {
		<-started
		time.Sleep(200 * time.Millisecond)
		close(block)
	}()
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := fx.hc.Get(fx.ts.URL + "/v1/tenants/" + tenantA + "/live-snapshot")
			if err == nil {
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()
	if n := fx.data.builds(tenantA); n > 3 {
		t.Fatalf("10 concurrent requests made %d builds", n)
	}
}

func TestReadCache_Bounded(t *testing.T) {
	c := newReadCache(3)
	for i, tn := range []string{"a", "b", "c", "d", "e"} {
		c.store(tn, uint64(i), LiveOrchestrationSnapshot{})
	}
	if c.size() != 3 {
		t.Fatalf("size %d", c.size())
	}
	if _, ok := c.get("e"); !ok {
		t.Fatal("newest evicted")
	}
	c.store("e", 1, LiveOrchestrationSnapshot{ServerTime: time.Unix(1, 0)})
	if e, _ := c.get("e"); e.gen != 4 {
		t.Fatal("older gen overwrote newer entry")
	}
}

func TestFeedViewer_LatestFrameWins(t *testing.T) {
	v := &feedViewer{ch: make(chan []byte, 1)}
	v.offer([]byte("1"))
	v.offer([]byte("2"))
	v.offer([]byte("3"))
	if got := string(<-v.ch); got != "3" {
		t.Fatalf("got %s", got)
	}
	select {
	case <-v.ch:
		t.Fatal("extra frame")
	default:
	}
}

func TestLive_ServerCloseEndsStreams(t *testing.T) {
	src := newFakeSource(true)
	fx := newLiveFixture(t, Options{}, src, testLiveConfig())
	c := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	c.next(t, 2*time.Second)
	_ = fx.srv.Close()
	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		t.Fatal("stream still open after Server.Close")
	}
	if fx.srv.live.hub.size() != 0 || src.openSubs() != 0 {
		t.Fatal("subscriptions left open")
	}
}

func TestLive_GoroutinesReturnToBaselineAfter50Clients(t *testing.T) {
	src := newFakeSource(true)
	cfg := testLiveConfig()
	cfg.heartbeat = 50 * time.Millisecond // exercise heartbeats too
	fx := newLiveFixture(t, Options{}, src, cfg)
	// Warm up the transport and server once so lazily started runtime
	// goroutines do not count against the baseline.
	w := openSSE(t, fx.hc, liveURL(fx, tenantA), nil)
	w.next(t, 2*time.Second)
	w.close()
	fx.hc.CloseIdleConnections()
	waitFor(t, 3*time.Second, "warm-up cleanup", func() bool { return fx.srv.live.hub.size() == 0 })
	time.Sleep(100 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	wf := "agent:" + tenantB + ":ops:g"
	urls := []string{
		liveURL(fx, tenantA), liveURL(fx, tenantB),
		fx.ts.URL + "/v1/tenants/" + tenantA + "/agent-stream",
		fx.ts.URL + "/v1/tenants/" + tenantB + "/agent-sessions/" + wf + "/stream",
	}
	var clients []*sseClient
	for i := 0; i < 50; i++ {
		c := openSSE(t, fx.hc, urls[i%len(urls)], nil)
		if c.status != 200 {
			t.Fatalf("status %d", c.status)
		}
		clients = append(clients, c)
	}
	for _, c := range clients {
		c.next(t, 3*time.Second)
	}
	if fx.srv.live.feedCount() != 4 || fx.srv.live.hub.size() != 2 {
		t.Fatalf("feeds=%d tenants=%d, want 4/2", fx.srv.live.feedCount(), fx.srv.live.hub.size())
	}
	src.change(tenantA)
	src.change(tenantB, wf)
	for _, c := range clients {
		c.close()
	}
	fx.hc.CloseIdleConnections()
	waitFor(t, 3*time.Second, "feeds stopped", func() bool { return fx.srv.live.feedCount() == 0 })
	waitFor(t, 3*time.Second, "hub refs released after linger", func() bool {
		return fx.srv.live.hub.size() == 0 && src.openSubs() == 0
	})
	goroutinesSettle(t, baseline, 5*time.Second)
}

func TestHub_LingerKeepsSubscriptionAcrossReacquire(t *testing.T) {
	src := newFakeSource(true)
	h := newHub(src, 200*time.Millisecond)
	defer h.close()
	sig, release := h.acquire(tenantA)
	waitFor(t, time.Second, "live", sig.live)
	release()
	release() // idempotent
	time.Sleep(50 * time.Millisecond)
	sig2, release2 := h.acquire(strings.ToUpper(tenantA)) // TenantKey form
	if sig2 != sig || src.subscribeCalls(tenantA) != 1 {
		t.Fatal("reacquire within linger must reuse the subscription")
	}
	release2()
	waitFor(t, time.Second, "linger close", func() bool { return h.size() == 0 && src.openSubs() == 0 })
	g := sig.gen()
	if g < 1 {
		t.Fatal("gen must count resync")
	}
}

func TestHub_GenCountsEveryEvent(t *testing.T) {
	src := newFakeSource(false)
	h := newHub(src, 0)
	defer h.close()
	sig, release := h.acquire(tenantA)
	defer release()
	waitFor(t, time.Second, "subscribed", func() bool { return src.subscribeCalls(tenantA) == 1 })
	var mu sync.Mutex
	var got []bool
	gens := []uint64{sig.gen()}
	cancel := sig.listen(func(c changes.Change, resync bool) {
		mu.Lock()
		got = append(got, resync)
		gens = append(gens, sig.gen())
		mu.Unlock()
	})
	defer cancel()
	waitFor(t, time.Second, "sub registered", func() bool { return src.openSubs() == 1 })
	src.emit(tenantA, sider.Event{Kind: sider.EventResync})
	src.change(tenantA)
	src.emit(tenantA, sider.Event{Kind: sider.EventDown})
	waitFor(t, time.Second, "3 events", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 3 })
	if sig.live() {
		t.Fatal("live after down")
	}
	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(gens); i++ {
		if gens[i] <= gens[i-1] {
			t.Fatalf("gen did not increase on every event: %v", gens)
		}
	}
	if !got[0] || got[1] || !got[2] {
		t.Fatalf("resync flags %v", got)
	}
}

func TestReadCache_EvictsExpiredOnInsert(t *testing.T) {
	c := newReadCache(100)
	c.ttl = 20 * time.Millisecond
	c.store("a", 1, LiveOrchestrationSnapshot{})
	time.Sleep(30 * time.Millisecond)
	c.store("b", 1, LiveOrchestrationSnapshot{})
	if _, ok := c.get("a"); ok || c.size() != 1 {
		t.Fatal("expired entry kept")
	}
}
