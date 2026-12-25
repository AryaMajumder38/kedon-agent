package api

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/workflow"
)

const (
	tenantA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	tenantB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
)

// ---- fake change source ----

type fakeSub struct {
	mu     sync.Mutex
	ch     chan sider.Event
	closed bool
}

func (s *fakeSub) Events() <-chan sider.Event { return s.ch }

func (s *fakeSub) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
}

func (s *fakeSub) send(ev sider.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		select {
		case s.ch <- ev:
		default:
		}
	}
}

type fakeSource struct {
	unhealthy atomic.Bool // Healthy() reports !unhealthy

	mu     sync.Mutex
	resync bool  // send EventResync right after subscribing
	err    error // SubscribeTenant error
	subs   map[string][]*fakeSub
	calls  map[string]int
}

func newFakeSource(resync bool) *fakeSource {
	return &fakeSource{resync: resync, subs: map[string][]*fakeSub{}, calls: map[string]int{}}
}

func (f *fakeSource) SubscribeTenant(ctx context.Context, tenant string) (changeSub, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[tenant]++
	if f.err != nil {
		return nil, f.err
	}
	s := &fakeSub{ch: make(chan sider.Event, 64)}
	if f.resync {
		s.ch <- sider.Event{Kind: sider.EventResync}
	}
	f.subs[tenant] = append(f.subs[tenant], s)
	return s, nil
}

func (f *fakeSource) Healthy() bool { return !f.unhealthy.Load() }

func (f *fakeSource) emit(tenant string, ev sider.Event) {
	f.mu.Lock()
	subs := append([]*fakeSub(nil), f.subs[tenant]...)
	f.mu.Unlock()
	for _, s := range subs {
		s.send(ev)
	}
}

func (f *fakeSource) change(tenant string, sessions ...string) {
	f.emit(tenant, sider.Event{Kind: sider.EventChange, Change: changes.Change{Tenant: tenant, Sessions: sessions}})
}

func (f *fakeSource) subscribeCalls(tenant string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[tenant]
}

func (f *fakeSource) openSubs() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, list := range f.subs {
		for _, s := range list {
			s.mu.Lock()
			if !s.closed {
				n++
			}
			s.mu.Unlock()
		}
	}
	return n
}

// ---- fake data builders ----

type fakeData struct {
	mu          sync.Mutex
	version     map[string]int
	liveBuilds  map[string]int
	fleetBuilds map[string]int
	pgBuilds    map[string]int // key tenant|wf
	liveQueries int
	liveTurn    int
	errs        map[string]error
	incomplete  bool
	block       chan struct{} // when set, the next live build waits on it
	started     chan struct{} // signalled when a blocked build starts
}

func newFakeData() *fakeData {
	return &fakeData{version: map[string]int{}, liveBuilds: map[string]int{},
		fleetBuilds: map[string]int{}, pgBuilds: map[string]int{}, errs: map[string]error{}}
}

func (d *fakeData) bump(tenant string) {
	d.mu.Lock()
	d.version[tenant]++
	d.mu.Unlock()
}

func (d *fakeData) builds(tenant string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.liveBuilds[tenant]
}

func (d *fakeData) fleet(tenant string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.fleetBuilds[tenant]
}

func (d *fakeData) pg(tenant, wf string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pgBuilds[tenant+"|"+wf]
}

func marker(tenant string, v int) string { return fmt.Sprintf("T-%s-v%d", tenant, v) }

func (d *fakeData) builders() liveBuilders {
	return liveBuilders{
		live: func(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, bool, error) {
			d.mu.Lock()
			d.liveBuilds[tenant]++
			block, started := d.block, d.started
			d.block = nil
			v, err, inc := d.version[tenant], d.errs[tenant], d.incomplete
			d.mu.Unlock()
			if block != nil {
				if started != nil {
					close(started)
				}
				<-block // v stays the version "read" before the block: stale on purpose
			}
			if err != nil {
				return LiveOrchestrationSnapshot{}, false, err
			}
			var snap LiveOrchestrationSnapshot
			snap.Dashboard.Tenant = ledger.Tenant{ID: tenant, Name: marker(tenant, v)}
			snap.Sessions = []ledger.AgentSession{}
			snap.ToolExecutions = []ledger.ToolExecution{}
			snap.Usage = ledger.DailyUsage{TenantID: tenant, Day: time.Now()} // volatile like GetDailyUsage
			snap.ServerTime = time.Now().UTC()
			return snap, !inc, nil
		},
		fleet: func(ctx context.Context, tenant string) (FleetStreamSnapshot, bool, error) {
			d.mu.Lock()
			d.fleetBuilds[tenant]++
			v, err := d.version[tenant], d.errs[tenant]
			d.mu.Unlock()
			if err != nil {
				return FleetStreamSnapshot{}, false, err
			}
			return FleetStreamSnapshot{TenantName: marker(tenant, v), Sessions: []ledger.AgentSession{},
				OpenHITL: []ledger.Escalation{}, Usage: ledger.DailyUsage{Day: time.Now()}, ServerTime: time.Now()}, true, nil
		},
		sessionPG: func(ctx context.Context, tenant, wf string) (sessionPGPart, bool, error) {
			d.mu.Lock()
			d.pgBuilds[tenant+"|"+wf]++
			v, err := d.version[tenant], d.errs[tenant+"|"+wf]
			d.mu.Unlock()
			if err != nil {
				return sessionPGPart{}, false, err
			}
			return sessionPGPart{Session: ledger.AgentSession{WorkflowID: wf, TenantID: tenant, Goal: marker(tenant, v)},
				Events: []AgentEvent{}, Children: []ledger.AgentSession{}, Escalations: []ledger.Escalation{},
				Usage: ledger.DailyUsage{Day: time.Now()}}, true, nil
		},
		sessionLive: func(ctx context.Context, wf string) *workflow.AgentLiveState {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.liveQueries++
			return &workflow.AgentLiveState{Turn: d.liveTurn}
		},
	}
}

// testLiveConfig keeps the production debounce/min-gap but makes the
// safety interval long, so any build in a test is caused by a change.
func testLiveConfig() liveConfig {
	c := defaultLiveConfig()
	c.safety = time.Hour
	c.cacheTTL = time.Hour
	return c
}

type liveFixture struct {
	srv  *Server
	ts   *httptest.Server
	src  *fakeSource
	data *fakeData
	hc   *http.Client
}

func newLiveFixture(t *testing.T, opts Options, src *fakeSource, cfg liveConfig) *liveFixture {
	t.Helper()
	srv := NewServer(opts)
	srv.live = newLiveState(srv, src)
	data := newFakeData()
	srv.live.b = data.builders()
	srv.live.cfg = cfg
	srv.live.hub.linger = 50 * time.Millisecond
	srv.live.hub.retry = 50 * time.Millisecond
	ts := httptest.NewServer(srv.Routes())
	hc := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(func() {
		_ = srv.Close() // makes open SSE handlers return
		hc.CloseIdleConnections()
		ts.Close()
	})
	return &liveFixture{srv: srv, ts: ts, src: src, data: data, hc: hc}
}

func (fx *liveFixture) signal(tenant string) *tenantSignal {
	h := fx.srv.live.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tenants[changes.TenantKey(tenant)]
}

func (fx *liveFixture) waitLive(t *testing.T, tenant string, want bool) {
	t.Helper()
	waitFor(t, 3*time.Second, fmt.Sprintf("signal %s live=%v", tenant, want), func() bool {
		ts := fx.signal(tenant)
		return ts != nil && ts.live() == want
	})
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---- SSE client ----

type sseMsg struct {
	event string
	data  string
}

type sseClient struct {
	status int
	body   string // for non-200
	frames chan sseMsg
	cancel context.CancelFunc
	done   chan struct{}
}

func openSSE(t *testing.T, hc *http.Client, url string, hdr map[string]string) *sseClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := hc.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("GET %s: %v", url, err)
	}
	c := &sseClient{status: resp.StatusCode, frames: make(chan sseMsg, 256), cancel: cancel, done: make(chan struct{})}
	if resp.StatusCode != 200 {
		b := new(strings.Builder)
		_, _ = bufio.NewReader(resp.Body).WriteTo(b)
		resp.Body.Close()
		c.body = b.String()
		close(c.done)
		close(c.frames)
		return c
	}
	go func() {
		defer close(c.done)
		defer close(c.frames)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		var ev string
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				ev = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				select {
				case c.frames <- sseMsg{event: ev, data: strings.TrimPrefix(line, "data: ")}:
				default:
				}
			}
		}
	}()
	return c
}

func (c *sseClient) close() {
	c.cancel()
	<-c.done
}

// next returns the next frame or fails after d.
func (c *sseClient) next(t *testing.T, d time.Duration) sseMsg {
	t.Helper()
	select {
	case m, ok := <-c.frames:
		if !ok {
			t.Fatal("stream ended")
		}
		return m
	case <-time.After(d):
		t.Fatalf("no frame within %v", d)
	}
	return sseMsg{}
}

// none asserts no frame arrives within d.
func (c *sseClient) none(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case m, ok := <-c.frames:
		if ok {
			t.Fatalf("unexpected frame: %s %.120s", m.event, m.data)
		}
	case <-time.After(d):
	}
}

// waitFrameContaining reads frames until one contains s.
func (c *sseClient) waitFrameContaining(t *testing.T, s string, d time.Duration) sseMsg {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case m, ok := <-c.frames:
			if !ok {
				t.Fatalf("stream ended before a frame containing %q", s)
			}
			if strings.Contains(m.data, s) {
				return m
			}
		case <-deadline:
			t.Fatalf("no frame containing %q within %v", s, d)
		}
	}
}

func goroutinesSettle(t *testing.T, baseline int, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	var n int
	for {
		runtime.GC()
		n = runtime.NumGoroutine()
		if n <= baseline {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Fatalf("goroutines: %d > baseline %d\n%s", n, baseline, buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
