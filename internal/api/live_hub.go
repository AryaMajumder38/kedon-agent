package api

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

// The live hub keeps at most one change subscription per tenant per API
// process and fans its events out to the live feeds and the read cache.
// Subscriptions are reference counted: the first acquire subscribes, the last
// release closes the subscription after a linger, so tab reloads and repeated
// cache reads do not churn connections.
//
// Change events are hints only (ids, no row data). Every consumer reloads
// from Postgres; a missed hint only delays a refresh until the safety poll.
//
// A signal counts as live only while its subscription is up AND the local
// bus's command side is healthy (changeSource.Healthy). The API's own commits
// are also applied locally and synchronously (Server.WrapChangeSink), so a
// read right after the API's own write never sees a pre-write cache entry.
// Hints lost only in another process (the worker) cannot be detected here;
// the feeds' live safety interval bounds that lag.
//
// Generations come from one hub-wide counter, so they never go backwards for
// a tenant, even when its signal lingers out and is created again while an
// older cache entry still exists.

const (
	defaultHubLinger = 60 * time.Second
	// defaultHubMaxTenants caps the subscribed tenants per process. Past
	// the cap acquire hands out a never-live signal without a subscription,
	// so those callers poll Postgres like the pre-Sider path.
	defaultHubMaxTenants = 1024
	// hubRetryEvery is how long a signal waits before subscribing again after
	// SubscribeTenant failed or the event stream ended unexpectedly. Feeds poll
	// Postgres at the old interval meanwhile.
	hubRetryEvery = 30 * time.Second
	// hubHealthEvery is how often the hub polls changeSource.Healthy so a
	// health transition wakes the feeds even when nobody asks live().
	hubHealthEvery = 250 * time.Millisecond
)

// changeSource is the subscription side of the change bus. *sider.Bus is
// adapted by busSource; tests inject a fake.
type changeSource interface {
	SubscribeTenant(ctx context.Context, tenant string) (changeSub, error)
	// Healthy reports whether the local command side (publishing hints) is
	// working. While false no signal is live: feeds poll and the read cache
	// is bypassed.
	Healthy() bool
}

// changeSub is one tenant subscription.
type changeSub interface {
	Events() <-chan sider.Event
	Close()
}

// busSource adapts *sider.Bus to changeSource.
type busSource struct {
	bus *sider.Bus
	// probing and lastProbe (unix nanos) pace recovery pings: Bus.Healthy
	// only turns true again after a command succeeds, and an idle API
	// process may send none, so the hub would stay in polling mode forever.
	probing   *atomic.Bool
	lastProbe *atomic.Int64
}

// busProbeEvery is the pace of recovery pings while the bus is unhealthy.
const busProbeEvery = time.Second

func newBusSource(b *sider.Bus) busSource {
	return busSource{bus: b, probing: new(atomic.Bool), lastProbe: new(atomic.Int64)}
}

func (b busSource) SubscribeTenant(ctx context.Context, tenant string) (changeSub, error) {
	sub, err := b.bus.SubscribeTenant(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if sub == nil { // never hand out a typed-nil interface
		return nil, errNoSubscription
	}
	return sub, nil
}

// Healthy reports b.bus.Healthy. While it is false it also starts at most one
// background Ping per busProbeEvery, so the bus can recover without traffic.
// It never blocks.
func (b busSource) Healthy() bool {
	if b.bus.Healthy() {
		return true
	}
	if b.probing == nil || b.bus == nil {
		return false
	}
	now := time.Now().UnixNano()
	if now-b.lastProbe.Load() < int64(busProbeEvery) || !b.probing.CompareAndSwap(false, true) {
		return false
	}
	b.lastProbe.Store(now)
	go func() {
		defer b.probing.Store(false)
		_ = b.bus.Ping(context.Background()) // bounded by the bus timeout; result feeds Healthy
	}()
	return false
}

type hubError string

func (e hubError) Error() string { return string(e) }

const errNoSubscription = hubError("live hub: no subscription")

// changeListener is called from the hub goroutine for every event of the
// tenant. resync is true when everything must be reloaded (the subscription
// came up again or went down, so hints may have been missed). Listeners must
// not block.
type changeListener func(c changes.Change, resync bool)

// hub owns the per-tenant signals.
type hub struct {
	src    changeSource
	linger time.Duration
	retry  time.Duration
	max    int // subscribed tenants cap; <= 0 means no cap
	// resyncHook, when set (tests), runs inside EventResync handling between
	// the gen bump and marking the signal live.
	resyncHook func(*tenantSignal)

	// genSeq is the hub-wide generation counter (see tenantSignal.bump).
	genSeq atomic.Uint64

	// lastHealthy is the last src.Healthy value acted on; healthMu
	// serializes the transitions (gen bump of every signal, then store).
	healthMu    sync.Mutex
	lastHealthy atomic.Bool

	mu      sync.Mutex
	tenants map[string]*tenantSignal
	closed  bool
	stopCh  chan struct{} // closed by close; stops the health loop
	wg      sync.WaitGroup
}

func newHub(src changeSource, linger time.Duration) *hub {
	h := &hub{src: src, linger: linger, retry: hubRetryEvery, max: defaultHubMaxTenants,
		tenants: map[string]*tenantSignal{}, stopCh: make(chan struct{})}
	h.lastHealthy.Store(true)
	h.wg.Add(1)
	go h.healthLoop()
	return h
}

// healthy reports src.Healthy. On a transition it first bumps the gen of
// every signal and wakes their listeners (resync), and only then records
// the new state, so a caller that sees healthy again also sees gens newer
// than any cache entry stored before or during the unhealthy period.
func (h *hub) healthy() bool {
	if h == nil || h.src == nil {
		return true
	}
	now := h.src.Healthy()
	if now == h.lastHealthy.Load() {
		return now
	}
	h.healthMu.Lock()
	defer h.healthMu.Unlock()
	if now != h.lastHealthy.Load() {
		h.mu.Lock()
		sigs := make([]*tenantSignal, 0, len(h.tenants))
		for _, ts := range h.tenants {
			sigs = append(sigs, ts)
		}
		h.mu.Unlock()
		for _, ts := range sigs {
			ts.bump()
			ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
		}
		h.lastHealthy.Store(now)
	}
	return now
}

// healthLoop polls healthy so feeds switch between push and polling soon
// after the bus health changes, not only at their next timer.
func (h *hub) healthLoop() {
	defer h.wg.Done()
	t := time.NewTicker(hubHealthEvery)
	defer t.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-t.C:
			h.healthy()
		}
	}
}

// tenantSignal is the shared, live view of one tenant's change stream.
type tenantSignal struct {
	h      *hub
	tenant string // changes.TenantKey form

	// guarded by h.mu
	refs      int
	lingerSeq uint64
	lingerTmr *time.Timer
	stopped   bool
	noLinger  bool          // never built and got ErrNotFound: stop at refs 0
	stopCh    chan struct{} // closed by stopLocked

	built      atomic.Bool // some build for the tenant succeeded
	isLive     atomic.Bool
	generation atomic.Uint64

	lmu       sync.Mutex
	listeners map[uint64]changeListener
	nextID    uint64
}

// live reports whether change hints are currently flowing: the subscription
// is up (after EventResync, before EventDown) and the local bus command side
// is healthy. When false, consumers poll Postgres and the read cache is
// neither served nor filled.
func (ts *tenantSignal) live() bool {
	return ts != nil && ts.isLive.Load() && ts.h.healthy()
}

// gen increases on every change, resync and down event of the tenant, on
// every local change (Server.WrapChangeSink) and on bus health transitions.
// A value read before a Postgres read identifies the data version that read
// can at best reflect. Values come from the hub-wide counter, so they never
// go backwards across signal incarnations.
func (ts *tenantSignal) gen() uint64 {
	if ts == nil {
		return 0
	}
	return ts.generation.Load()
}

// bump moves the signal to a fresh hub-wide generation. Concurrent bumps
// (hub goroutine, local writes, health transitions) keep the larger value,
// so gen never decreases.
func (ts *tenantSignal) bump() {
	n := ts.h.genSeq.Add(1)
	for {
		old := ts.generation.Load()
		if old >= n || ts.generation.CompareAndSwap(old, n) {
			return
		}
	}
}

// applyChange bumps gen and wakes the listeners for a change of this tenant.
// It is the path of a received EventChange and of a local change.
func (ts *tenantSignal) applyChange(c changes.Change) {
	c.Tenant = ts.tenant
	ts.bump()
	ts.notify(c, false)
}

// listen registers fn and returns a function that removes it.
func (ts *tenantSignal) listen(fn changeListener) (cancel func()) {
	ts.lmu.Lock()
	ts.nextID++
	id := ts.nextID
	ts.listeners[id] = fn
	ts.lmu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			ts.lmu.Lock()
			delete(ts.listeners, id)
			ts.lmu.Unlock()
		})
	}
}

func (ts *tenantSignal) notify(c changes.Change, resync bool) {
	ts.lmu.Lock()
	defer ts.lmu.Unlock()
	for _, fn := range ts.listeners {
		fn(c, resync)
	}
}

// acquire returns the tenant's signal (subscribing on first use) and a
// release func. release is idempotent. After close, or when the hub already
// holds max tenants, it returns a signal that is never live and has no
// subscription, so callers poll Postgres (no error).
func (h *hub) acquire(tenant string) (*tenantSignal, func()) {
	key := changes.TenantKey(tenant)
	h.mu.Lock()
	defer h.mu.Unlock()
	ts := h.tenants[key]
	if h.closed || (ts == nil && h.max > 0 && len(h.tenants) >= h.max) {
		return &tenantSignal{h: h, tenant: key, listeners: map[uint64]changeListener{}}, func() {}
	}
	if ts == nil {
		ts = &tenantSignal{h: h, tenant: key, stopCh: make(chan struct{}), listeners: map[uint64]changeListener{}}
		ts.generation.Store(h.genSeq.Add(1))
		h.tenants[key] = ts
		h.wg.Add(1)
		go ts.run()
	}
	ts.refs++
	if ts.lingerTmr != nil {
		ts.lingerTmr.Stop()
		ts.lingerTmr = nil
		ts.lingerSeq++
	}
	var once sync.Once
	return ts, func() { once.Do(func() { h.release(ts) }) }
}

func (h *hub) release(ts *tenantSignal) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ts.stopped {
		return
	}
	ts.refs--
	if ts.refs > 0 {
		return
	}
	if h.linger <= 0 || ts.noLinger {
		h.stopLocked(ts)
		return
	}
	ts.lingerSeq++
	seq := ts.lingerSeq
	ts.lingerTmr = time.AfterFunc(h.linger, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if ts.refs == 0 && ts.lingerSeq == seq && !ts.stopped {
			h.stopLocked(ts)
		}
	})
}

// stopLocked removes ts from the hub and stops its goroutine. h.mu held.
func (h *hub) stopLocked(ts *tenantSignal) {
	if ts.stopped {
		return
	}
	ts.stopped = true
	if ts.lingerTmr != nil {
		ts.lingerTmr.Stop()
		ts.lingerTmr = nil
	}
	if h.tenants[ts.tenant] == ts {
		delete(h.tenants, ts.tenant)
	}
	close(ts.stopCh)
}

// buildOK records that a build for ts's tenant succeeded (the tenant exists).
func (h *hub) buildOK(ts *tenantSignal) {
	if ts.built.Load() {
		return
	}
	h.mu.Lock()
	ts.built.Store(true)
	ts.noLinger = false
	h.mu.Unlock()
}

// readFailed handles a build or old-path read for the tenant that failed
// (ledger.ErrNotFound, a cancelled request, any error). A signal that never
// had a successful build is stopped without linger once its refs reach 0,
// so requests for unknown tenants, or abandoned ones, do not hold
// subscriptions.
func (h *hub) readFailed(tenant string) {
	key := changes.TenantKey(tenant)
	h.mu.Lock()
	defer h.mu.Unlock()
	ts := h.tenants[key]
	if ts == nil || ts.built.Load() {
		return
	}
	ts.noLinger = true
	if ts.refs == 0 {
		h.stopLocked(ts)
	}
}

// localChanged applies a change committed by this process: when the
// tenant's signal exists it bumps gen and wakes the matching feeds, exactly
// like a received EventChange. It never creates a signal or subscription.
func (h *hub) localChanged(c changes.Change) {
	key := changes.TenantKey(c.Tenant)
	if key == "" {
		return
	}
	h.mu.Lock()
	ts := h.tenants[key]
	h.mu.Unlock()
	if ts == nil {
		return
	}
	ts.applyChange(c)
}

// size returns the number of subscribed tenants (tests).
func (h *hub) size() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.tenants)
}

// close stops every subscription and waits for the hub goroutines (bounded).
func (h *hub) close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	close(h.stopCh)
	for _, ts := range h.tenants {
		h.stopLocked(ts)
	}
	h.mu.Unlock()
	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
}

// run subscribes and translates events until the signal is stopped.
func (ts *tenantSignal) run() {
	defer ts.h.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-ts.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		sub, err := ts.h.src.SubscribeTenant(ctx, ts.tenant)
		if err == nil && sub != nil {
			ts.consume(sub)
			sub.Close()
			if ts.markDown() {
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			}
		}
		select {
		case <-ts.stopCh:
			return
		case <-time.After(ts.h.retry):
		}
	}
}

// markDown sets live=false and bumps gen; it reports whether it was live.
func (ts *tenantSignal) markDown() bool {
	was := ts.isLive.Swap(false)
	ts.bump()
	return was
}

// consume reads events until the subscription ends or the signal stops.
func (ts *tenantSignal) consume(sub changeSub) {
	events := sub.Events()
	if events == nil {
		return
	}
	for {
		select {
		case <-ts.stopCh:
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			switch ev.Kind {
			case sider.EventChange:
				c := ev.Change
				// Defense in depth: the channel name already scopes the tenant.
				if c.Tenant != "" && changes.TenantKey(c.Tenant) != ts.tenant {
					continue
				}
				ts.applyChange(c)
			case sider.EventResync:
				// Bump before marking live: a reader that sees live==true
				// then also sees the new gen, never an entry stored while
				// down.
				ts.bump()
				if ts.h.resyncHook != nil {
					ts.h.resyncHook(ts)
				}
				ts.isLive.Store(true)
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			case sider.EventDown:
				ts.isLive.Store(false)
				ts.bump()
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			}
		}
	}
}
