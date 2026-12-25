package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
)

// Shared live feeds (Sider-backed path only; Options.Bus non-nil).
//
// One feed per (kind, tenant[, workflow id]) per API process builds the
// stream payload once and fans the SSE frame out to every connected viewer,
// instead of one builder and ticker per client. A feed rebuilds when a change
// hint for its tenant arrives (debounced), on a safety timer while hints flow,
// and at the old poll interval while they do not (Sider down, not yet
// subscribed, or the local bus unhealthy). It only sends a frame when the
// payload hash changed. The safety interval also bounds the lag when only
// another process's hints are lost (for example the worker's), which this
// process cannot detect.
//
// Payloads do not depend on the caller's role or principal today (no GET
// handler reads them), so sharing per tenant is safe. If a read ever becomes
// role-dependent, the feed key and the read-cache key MUST include the role.
//
// Snapshots (names, phones, message bodies) stay in process memory; Sider
// only carries id-only change hints.

const (
	feedKindLive    = "orchestration"
	feedKindFleet   = "fleet"
	feedKindSession = "snapshot"
)

// liveConfig holds the live path timings; tests shorten them.
type liveConfig struct {
	pollLive     time.Duration // old /live-stream poll interval
	pollFleet    time.Duration // old /agent-stream poll interval
	pollSession  time.Duration // old /agent-sessions/{id}/stream poll interval
	sessionQuery time.Duration // Temporal re-query interval for session feeds
	safety       time.Duration // rebuild interval while hints flow
	debounce     time.Duration // wait after a wake before building
	minGap       time.Duration // minimum time between two builds of one feed
	heartbeat    time.Duration // SSE comment heartbeat
	cacheTTL     time.Duration // max age of a read-cache entry
	buildTimeout time.Duration // bound for one shared build
}

func defaultLiveConfig() liveConfig {
	return liveConfig{
		pollLive:     1200 * time.Millisecond,
		pollFleet:    1500 * time.Millisecond,
		pollSession:  1 * time.Second,
		sessionQuery: 1 * time.Second,
		safety:       5 * time.Second,
		debounce:     50 * time.Millisecond,
		minGap:       250 * time.Millisecond,
		heartbeat:    15 * time.Second,
		cacheTTL:     2 * time.Second,
		buildTimeout: 30 * time.Second,
	}
}

// liveState is the Sider-backed live machinery of a Server. It is nil when
// Options.Bus is nil, and then every handler runs its old code path.
type liveState struct {
	hub   *hub
	b     liveBuilders
	cfg   liveConfig
	cache *readCache
	sf    singleflight.Group

	mu     sync.Mutex
	feeds  map[feedKey]*feed
	closed bool
	wg     sync.WaitGroup
}

func newLiveState(s *Server, src changeSource) *liveState {
	return &liveState{
		hub:   newHub(src, defaultHubLinger),
		b:     s.defaultLiveBuilders(),
		cfg:   defaultLiveConfig(),
		cache: newReadCache(defaultCacheMaxTenants),
		feeds: map[feedKey]*feed{},
	}
}

// close stops every feed and subscription. Open SSE handlers return.
func (lv *liveState) close() {
	lv.mu.Lock()
	if lv.closed {
		lv.mu.Unlock()
		return
	}
	lv.closed = true
	for k, f := range lv.feeds {
		delete(lv.feeds, k)
		f.cancel()
	}
	lv.mu.Unlock()
	done := make(chan struct{})
	go func() { lv.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
	lv.hub.close()
}

// feedCount returns the number of running feeds (tests).
func (lv *liveState) feedCount() int {
	lv.mu.Lock()
	defer lv.mu.Unlock()
	return len(lv.feeds)
}

type feedKey struct {
	kind   string
	tenant string
	wfID   string
}

type feedResult struct {
	frame    []byte // full SSE frame: "event: X\ndata: ...\n\n"
	hash     string
	complete bool
	err      error
}

type feedSpec struct {
	key  feedKey
	poll time.Duration // rebuild interval while the tenant signal is not live
	// light, when > 0, calls build(ctx, false) at this interval while the
	// signal is live (session feeds: Temporal state changes without commits).
	light time.Duration
	// match decides whether a change event wakes the feed.
	match func(c changes.Change, resync bool) bool
	// build returns a frame. full=false may reuse the last Postgres data.
	// It is only ever called from the feed goroutine.
	build func(ctx context.Context, full bool) feedResult
}

type feedViewer struct{ ch chan []byte }

// offer delivers frame with latest-frame-wins semantics: an unread older
// frame is dropped so a slow client never blocks the feed.
func (v *feedViewer) offer(frame []byte) {
	select {
	case v.ch <- frame:
		return
	default:
	}
	select {
	case <-v.ch:
	default:
	}
	select {
	case v.ch <- frame:
	default:
	}
}

type feed struct {
	lv         *liveState
	spec       feedSpec
	sig        *tenantSignal
	releaseSig func()
	unlisten   func()
	wake       chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc

	mu       sync.Mutex // guards viewers, cur, lastHash
	viewers  map[*feedViewer]struct{}
	cur      []byte
	lastHash string

	first    chan struct{} // closed after the first build
	firstErr error         // written before first is closed
	// firstCancelled: the first build failed while the feed context was
	// already cancelled (Close, or the last viewer left), not on its own.
	firstCancelled bool // written before first is closed

	builds atomic.Int64 // full + light builds (tests)
}

// join attaches a viewer to the feed for spec.key, starting the feed if
// needed. It returns nil when the live state is closed.
func (lv *liveState) join(spec feedSpec) (*feed, *feedViewer, func()) {
	lv.mu.Lock()
	defer lv.mu.Unlock()
	if lv.closed {
		return nil, nil, nil
	}
	f := lv.feeds[spec.key]
	if f == nil {
		f = lv.startFeedLocked(spec)
	}
	v := &feedViewer{ch: make(chan []byte, 1)}
	f.mu.Lock()
	f.viewers[v] = struct{}{}
	if f.cur != nil {
		v.ch <- f.cur
	}
	f.mu.Unlock()
	var once sync.Once
	return f, v, func() { once.Do(func() { lv.leave(f, v) }) }
}

func (lv *liveState) startFeedLocked(spec feedSpec) *feed {
	ctx, cancel := context.WithCancel(context.Background())
	f := &feed{
		lv: lv, spec: spec, wake: make(chan struct{}, 1), ctx: ctx, cancel: cancel,
		viewers: map[*feedViewer]struct{}{}, first: make(chan struct{}),
	}
	f.sig, f.releaseSig = lv.hub.acquire(spec.key.tenant)
	match := spec.match
	f.unlisten = f.sig.listen(func(c changes.Change, resync bool) {
		if match == nil || match(c, resync) {
			select {
			case f.wake <- struct{}{}:
			default:
			}
		}
	})
	lv.feeds[spec.key] = f
	lv.wg.Add(1)
	go f.run()
	return f
}

// leave detaches v; the last viewer stops the feed at once.
func (lv *liveState) leave(f *feed, v *feedViewer) {
	lv.mu.Lock()
	defer lv.mu.Unlock()
	f.mu.Lock()
	delete(f.viewers, v)
	empty := len(f.viewers) == 0
	f.mu.Unlock()
	if !empty {
		return
	}
	if lv.feeds[f.spec.key] == f {
		delete(lv.feeds, f.spec.key)
	}
	f.cancel()
}

func (f *feed) run() {
	defer f.lv.wg.Done()
	defer f.releaseSig()
	defer f.unlisten()
	defer f.cancel()

	res := f.doBuild(true)
	if res.err != nil {
		// A tenant whose first read failed (unknown tenant, unknown session,
		// client gone, cancelled, Postgres error) must not keep its
		// subscription for the linger. readFailed ignores signals that
		// already had a successful build, so a watched tenant keeps its
		// linger and at worst a brand-new tenant loses it once.
		f.lv.hub.readFailed(f.spec.key.tenant)
		// Unregister first so a new viewer starts a fresh feed instead of
		// inheriting this error; viewers already waiting get it.
		f.lv.mu.Lock()
		if f.lv.feeds[f.spec.key] == f {
			delete(f.lv.feeds, f.spec.key)
		}
		f.firstErr = res.err
		f.firstCancelled = f.ctx.Err() != nil // before the deferred cancel
		close(f.first)
		f.lv.mu.Unlock()
		return
	}
	f.lv.hub.buildOK(f.sig)
	f.publish(res)
	close(f.first)

	cfg := f.lv.cfg
	lastBuild := time.Now()
	lastFull := lastBuild
	// retry: the last full build failed or was incomplete. The next one then
	// comes at the old poll interval even while live, as the old per-client
	// loop retried at its next tick; the hint that woke it is already used.
	retry := !res.complete
	var lightC <-chan time.Time
	if f.spec.light > 0 {
		lt := time.NewTicker(f.spec.light)
		defer lt.Stop()
		lightC = lt.C
	}
	for {
		live := f.sig.live()
		interval := cfg.safety
		if !live || retry {
			interval = f.spec.poll
		}
		timer := time.NewTimer(max(0, time.Until(lastFull.Add(interval))))
		var lc <-chan time.Time
		if live {
			lc = lightC
		}
		full := true
		select {
		case <-f.ctx.Done():
			timer.Stop()
			return
		case <-f.wake:
			timer.Stop()
			if !f.sleep(cfg.debounce) {
				return
			}
			if gap := cfg.minGap - time.Since(lastBuild); gap > 0 && !f.sleep(gap) {
				return
			}
			select { // coalesce wakes that arrived while debouncing
			case <-f.wake:
			default:
			}
		case <-timer.C:
		case <-lc:
			timer.Stop()
			full = false
		}
		if f.ctx.Err() != nil {
			return
		}
		res := f.doBuild(full)
		lastBuild = time.Now()
		if full {
			lastFull = lastBuild
			retry = res.err != nil || !res.complete
		}
		if res.err != nil {
			continue // as today: a failed rebuild is skipped (retried at the poll interval)
		}
		f.publish(res)
	}
}

func (f *feed) sleep(d time.Duration) bool {
	if d <= 0 {
		return f.ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-f.ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (f *feed) doBuild(full bool) (res feedResult) {
	f.builds.Add(1)
	defer func() {
		if p := recover(); p != nil {
			slog.Error("live feed build panicked", "kind", f.spec.key.kind, "panic", fmt.Sprint(p))
			res = feedResult{err: fmt.Errorf("live feed build panic: %v", p)}
		}
	}()
	return f.spec.build(f.ctx, full)
}

// publish stores the frame and sends it to every viewer if its hash changed.
func (f *feed) publish(res feedResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cur != nil && res.hash == f.lastHash {
		return
	}
	f.cur, f.lastHash = res.frame, res.hash
	for v := range f.viewers {
		v.offer(res.frame)
	}
}

func sseFrame(event string, payload any) []byte {
	b, _ := json.Marshal(payload)
	return fmt.Appendf(nil, "event: %s\ndata: %s\n\n", event, b)
}

// ---- feed specs ----

func matchAny(changes.Change, bool) bool { return true }

func (lv *liveState) liveFeedSpec(tenant string) feedSpec {
	return feedSpec{
		key:   feedKey{kind: feedKindLive, tenant: tenant},
		poll:  lv.cfg.pollLive,
		match: matchAny,
		build: func(ctx context.Context, _ bool) feedResult {
			snap, complete, err := lv.buildLiveShared(ctx, tenant)
			if err != nil {
				return feedResult{err: err}
			}
			return feedResult{frame: sseFrame(feedKindLive, snap), hash: liveSnapshotHash(snap), complete: complete}
		},
	}
}

func (lv *liveState) fleetFeedSpec(tenant string) feedSpec {
	return feedSpec{
		key:   feedKey{kind: feedKindFleet, tenant: tenant},
		poll:  lv.cfg.pollFleet,
		match: matchAny,
		build: func(ctx context.Context, _ bool) feedResult {
			snap, complete, err := lv.b.fleet(ctx, tenant)
			if err != nil {
				return feedResult{err: err}
			}
			return feedResult{frame: sseFrame(feedKindFleet, snap), hash: fleetSnapshotHash(snap), complete: complete}
		},
	}
}

func (lv *liveState) sessionFeedSpec(tenant, wfID string) feedSpec {
	// Goroutine-confined to the feed: build is only called from feed.run.
	var pg *sessionPGPart
	var pgComplete bool
	return feedSpec{
		key:   feedKey{kind: feedKindSession, tenant: tenant, wfID: wfID},
		poll:  lv.cfg.pollSession,
		light: lv.cfg.sessionQuery,
		match: func(c changes.Change, resync bool) bool { return resync || c.Touches(wfID) },
		build: func(ctx context.Context, full bool) feedResult {
			if full || pg == nil {
				part, complete, err := lv.b.sessionPG(ctx, tenant, wfID)
				if err != nil {
					return feedResult{err: err}
				}
				pg, pgComplete = &part, complete
			}
			b := pg.bundle(lv.b.sessionLive(ctx, wfID))
			return feedResult{frame: sseFrame(feedKindSession, b), hash: sessionBundleHash(b), complete: pgComplete}
		},
	}
}

// buildLiveShared builds the live snapshot once per (tenant, gen) across the
// live feed and read-cache requests, and stores complete results in the
// cache under the gen read BEFORE the Postgres reads, but only when the
// signal was live at that point (an entry built while hints may be missed
// is never stored). live is read before gen: going live bumps gen first, so
// a live==true reading always pairs with the post-resync gen.
func (lv *liveState) buildLiveShared(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, bool, error) {
	sig, release := lv.hub.acquire(tenant)
	defer release()
	live := sig.live()
	g := sig.gen()
	type built struct {
		snap     LiveOrchestrationSnapshot
		complete bool
	}
	v, err, _ := lv.sf.Do(tenant+"\x00"+strconv.FormatUint(g, 10), func() (out any, err error) {
		defer func() {
			if p := recover(); p != nil {
				slog.Error("live snapshot build panicked", "panic", fmt.Sprint(p))
				out, err = nil, fmt.Errorf("live snapshot build panic: %v", p)
			}
		}()
		// Detached so one leaving caller does not fail the others sharing it.
		bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lv.cfg.buildTimeout)
		defer cancel()
		snap, complete, err := lv.b.live(bctx, tenant)
		if err != nil {
			return nil, err
		}
		if complete && live {
			lv.cache.store(tenant, g, snap)
		}
		return built{snap: snap, complete: complete}, nil
	})
	if err != nil {
		lv.hub.readFailed(tenant)
		return LiveOrchestrationSnapshot{}, false, err
	}
	lv.hub.buildOK(sig)
	b := v.(built)
	return b.snap, b.complete, nil
}

// ---- SSE serving ----

// serveFeed is the shared-feed version of the three SSE handlers. It always
// reports true (handled); after Close it drops the connection without a
// response (abortStream) rather than falling back, so EventSource reconnects.
func (s *Server) serveFeed(w http.ResponseWriter, r *http.Request, spec feedSpec, notFoundMsg, failMsg string) bool {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "streaming unsupported")
		return true
	}
	f, v, leave := s.live.join(spec)
	if f == nil {
		// Closed for shutdown. The old loop would hold Shutdown until its
		// deadline (request contexts are not cancelled), and a non-200 answer
		// makes EventSource give up for good, so abort the connection: the
		// browser sees a network error and reconnects (to the next instance).
		abortStream()
	}
	defer leave()

	select {
	case <-f.first:
	case <-r.Context().Done():
		return true
	case <-f.ctx.Done():
		// Server closing before the first frame: abort so EventSource
		// reconnects (see above).
		select {
		case <-f.first:
		default:
			abortStream()
		}
	}
	if err := f.firstErr; err != nil {
		if errors.Is(err, ledger.ErrNotFound) {
			writeErr(w, 404, notFoundMsg)
			return true
		}
		if f.firstCancelled {
			// The first build was cancelled by Close (shutdown): abort so
			// EventSource reconnects instead of giving up on a 500.
			abortStream()
		}
		writeErr(w, 500, failMsg)
		return true
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ping := time.NewTicker(s.live.cfg.heartbeat)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return true
		case <-f.ctx.Done():
			return true
		case <-ping.C:
			_, _ = fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		case frame := <-v.ch:
			_, _ = w.Write(frame)
			flusher.Flush()
		}
	}
}

func (s *Server) streamLiveShared(w http.ResponseWriter, r *http.Request) bool {
	tenant := changes.TenantKey(r.PathValue("tenant"))
	return s.serveFeed(w, r, s.live.liveFeedSpec(tenant), "unknown tenant", "failed to open live orchestration stream")
}

func (s *Server) streamFleetShared(w http.ResponseWriter, r *http.Request) bool {
	tenant := changes.TenantKey(r.PathValue("tenant"))
	return s.serveFeed(w, r, s.live.fleetFeedSpec(tenant), "unknown tenant", "failed to open fleet stream")
}

func (s *Server) streamSessionShared(w http.ResponseWriter, r *http.Request) bool {
	tenant := changes.TenantKey(r.PathValue("tenant"))
	return s.serveFeed(w, r, s.live.sessionFeedSpec(tenant, r.PathValue("id")), "unknown agent session", "failed to open agent event stream")
}

// abortStream ends the request by dropping the connection without a
// response. net/http recovers http.ErrAbortHandler silently.
func abortStream() { panic(http.ErrAbortHandler) }
