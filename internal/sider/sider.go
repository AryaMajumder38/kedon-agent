// Package sider is sutr-os's optional link to a Sider v2.2 server
// (github.com/AgnibhaRay/sider). It carries two things only:
//
//   - change hints (ids only) published after Postgres commits, and the
//     per-tenant subscriptions that wake live views;
//   - fixed-window rate-limit counters.
//
// Postgres and Temporal stay the source of truth. Nothing about money, stock,
// ledgers, idempotency, approvals, token budgets or autonomy limits reads from
// or depends on Sider. Every method is nil-safe and fails soft: with Sider
// unset, down, slow, or restarting, callers keep working on Postgres alone,
// startup never blocks, and logs report state changes rather than every error.
//
// Never call this package from Temporal workflow code (determinism): only
// activities, the ledger store, and API handlers may use it.
package sider

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// ErrInsecure is returned by New when the address is reachable beyond
// loopback and no token is configured.
var ErrInsecure = errors.New("sider: SUTR_SIDER_TOKEN is required when SUTR_SIDER_ADDR is not a loopback address")

// ErrDisabled is returned by Ping and SubscribeTenant on a nil Bus (Sider not
// configured).
var ErrDisabled = errors.New("sider: not configured")

// errBusClosed is returned by Ping and SubscribeTenant after Close.
var errBusClosed = errors.New("sider: bus closed")

const (
	defaultTimeout = 250 * time.Millisecond
	queueCap       = 1024 // queued changes before Changed drops
	eventsCap      = 64   // TenantSub.Events buffer
	breakerMin     = 500 * time.Millisecond
	breakerMax     = 5 * time.Second
	logEvery       = 30 * time.Second // state-change log lines, at most once per kind
	flushFor       = 500 * time.Millisecond
	// healthFor is how long Healthy stays false after a command failed.
	healthFor = 5 * time.Second
	// rateSlack keeps a rate-limit key alive a little past its window so a
	// replica with a slightly late clock still finds it.
	rateSlack = 5 * time.Second
)

// Options configures a Bus.
type Options struct {
	Addr    string        // host:port; empty disables Sider (New returns nil, nil)
	Token   string        // AUTH token; required unless Addr is loopback
	TLS     bool          // dial with TLS (system roots, ServerName = host)
	Timeout time.Duration // deadline for each command; <= 0 means 250ms
	Logger  *slog.Logger  // nil means slog.Default()
	Process string        // "api" or "worker", for log lines only
}

// Bus is a fail-soft Sider client. A nil *Bus is valid and does nothing.
type Bus struct {
	cl      *client.Client // commands (Publish, rate limits, Ping)
	subCl   *client.Client // subscriptions only; longer read timeout for PING replies
	timeout time.Duration
	token   string // kept only to redact it from error text; never logged
	log     *slog.Logger

	queue     chan changes.Change
	closing   chan struct{} // closed when Close starts
	closeAt   time.Time     // when Close started; read only after <-closing
	pubDone   chan struct{} // closed when the publisher has exited
	closed    atomic.Bool
	closeOnce sync.Once

	born      time.Time     // monotonic base for lastFail
	lastFail  atomic.Int64  // time.Since(born) of the last command failure; 0 = none
	healthFor time.Duration // Healthy is false this long after a failure

	brk    breaker
	cmdLog *stateLog // reachability of commands
	subLog *stateLog // aggregate subscription state (count of down subs)

	subsMu     sync.Mutex
	subs       map[*TenantSub]struct{}
	subsClosed bool

	published, dropped, failed atomic.Uint64
}

// New validates the options and builds a Bus without connecting.
// It returns (nil, nil) when opts.Addr is empty and ErrInsecure when the
// token rule is not met. It never logs the token.
func New(opts Options) (*Bus, error) {
	if opts.Addr == "" {
		return nil, nil
	}
	host, port, err := net.SplitHostPort(opts.Addr)
	if err != nil {
		return nil, fmt.Errorf("sider: invalid address %q: want host:port", opts.Addr)
	}
	if host == "" {
		return nil, fmt.Errorf("sider: invalid address %q: host is empty", opts.Addr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return nil, fmt.Errorf("sider: invalid address %q: bad port", opts.Addr)
	}
	if opts.Token == "" && !isLoopback(host) {
		return nil, ErrInsecure
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	var tlsConf *tls.Config
	if opts.TLS {
		tlsConf = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	}
	dial := min(4*timeout, time.Second)
	cl, err := client.New(client.Options{
		Addr: opts.Addr, Token: opts.Token, TLS: tlsConf,
		PoolSize: 16, DialTimeout: dial, ReadTimeout: timeout, WriteTimeout: timeout,
		MaxRetries: 1,
	})
	if err != nil {
		return nil, redactErr(err, opts.Token)
	}
	// Subscriptions run on their own client: the Sider client waits ReadTimeout
	// for the reply to its keep-alive PING, and a 250ms command timeout would
	// make subscriptions flap (each flap costs every viewer a rebuild) on a busy
	// network. Commands keep the short timeout.
	subWait := max(4*timeout, time.Second)
	subCl, err := client.New(client.Options{
		Addr: opts.Addr, Token: opts.Token, TLS: tlsConf,
		PoolSize: 1, DialTimeout: dial, ReadTimeout: subWait, WriteTimeout: subWait,
		MaxRetries: 1,
	})
	if err != nil {
		_ = cl.Close()
		return nil, redactErr(err, opts.Token)
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("component", "sider", "addr", opts.Addr)
	if opts.Process != "" {
		log = log.With("process", opts.Process)
	}
	b := &Bus{
		cl: cl, subCl: subCl, timeout: timeout, token: opts.Token, log: log,
		queue:   make(chan changes.Change, queueCap),
		closing: make(chan struct{}),
		pubDone: make(chan struct{}),
		subs:    make(map[*TenantSub]struct{}),
		born:    time.Now(), healthFor: healthFor,
	}
	b.cmdLog = &stateLog{every: logEvery, emit: b.logCmdState}
	b.subLog = &stateLog{every: logEvery, emit: b.logSubState}
	go b.publishLoop()
	return b, nil
}

// isLoopback reports whether host is localhost, 127.0.0.0/8 or ::1.
func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Enabled reports whether b is a configured bus.
func (b *Bus) Enabled() bool { return b != nil }

// Changed implements changes.Sink. It queues an asynchronous publish to
// changes.Channel(c.Tenant) and returns at once; it never blocks the caller
// and never fails the caller's write. Queued changes may be merged per tenant
// and are dropped (counted in Stats) when the queue is full or Sider is down.
func (b *Bus) Changed(ctx context.Context, c changes.Change) {
	if b == nil {
		return
	}
	c.Tenant = changes.TenantKey(c.Tenant)
	if c.Tenant == "" {
		return
	}
	if b.closed.Load() || b.brk.open() {
		b.dropped.Add(1)
		return
	}
	c.Sessions = slices.Clone(c.Sessions) // the caller may reuse its slice
	select {
	case b.queue <- c:
	default:
		b.dropped.Add(1)
	}
}

var _ changes.Sink = (*Bus)(nil)

// publishLoop is the single publisher. It drains the queue, merges what is
// pending per tenant, and publishes each batch in one round trip. On Close it
// flushes what is left until flushFor after Close started.
func (b *Bus) publishLoop() {
	defer close(b.pubDone)
	for {
		select {
		case c := <-b.queue:
			b.publishBatch(c, time.Time{})
		case <-b.closing:
			deadline := b.closeAt.Add(flushFor)
			for {
				select {
				case c := <-b.queue:
					b.publishBatch(c, deadline)
				default:
					return
				}
			}
		}
	}
}

// publishBatch merges first with whatever else is queued (up to queueCap
// changes) and publishes one change per tenant. deadline, when set, bounds
// the flush on Close.
func (b *Bus) publishBatch(first changes.Change, deadline time.Time) {
	order := []string{first.Tenant}
	pending := map[string]changes.Change{first.Tenant: first}
collect:
	for range queueCap {
		select {
		case c := <-b.queue:
			if prev, ok := pending[c.Tenant]; ok {
				pending[c.Tenant] = changes.Merge(prev, c)
			} else {
				order = append(order, c.Tenant)
				pending[c.Tenant] = c
			}
		default:
			break collect
		}
	}
	if deadline.IsZero() {
		// Close may have started while this batch was collected: it then
		// gets only what is left of the flush, like the rest of the queue.
		select {
		case <-b.closing:
			deadline = b.closeAt.Add(flushFor)
		default:
		}
	}
	batch := make([]changes.Change, len(order))
	for i, t := range order {
		batch[i] = pending[t]
	}
	b.publish(batch, deadline)
}

// publish sends a batch (one change per tenant) as a single pipeline: one
// round trip and one timeout however many tenants it holds, so a batch in
// flight delays Close by at most one command timeout. Each change is sent at
// most once: PUBLISH is not repeatable in the client (a pipeline holding one
// is retried only if nothing was sent) and is never retried here. Every
// change ends up counted once, as Published, Failed or Dropped.
func (b *Bus) publish(batch []changes.Change, deadline time.Time) {
	n := uint64(len(batch))
	timeout := b.timeout
	if !deadline.IsZero() {
		timeout = min(timeout, time.Until(deadline))
		if timeout <= 0 {
			b.dropped.Add(n)
			return
		}
	}
	ok, probe := b.brk.begin()
	if !ok {
		b.dropped.Add(n)
		return
	}
	p := b.cl.Pipeline()
	res := make([]*client.Result[int64], len(batch))
	for i, c := range batch {
		res[i] = p.Publish(changes.Channel(c.Tenant), changes.Encode(c))
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	err := p.Exec(ctx)
	cancel()
	var sent uint64
	for _, r := range res {
		if _, e := r.Result(); e == nil {
			sent++
		}
	}
	lost := n - sent
	b.published.Add(sent)
	if err == nil && lost > 0 {
		err = errors.New("sider: publish failed") // not expected: Exec reports any command error
	}
	if !b.reportN(err, probe, lost) {
		b.dropped.Add(lost) // shutting down
	}
}

// cmdCtx bounds one command. The caller's cancellation is ignored (a write
// that committed must still be able to notify) but its values are kept.
func (b *Bus) cmdCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), b.timeout)
}

// do runs f through the breaker with a per-command timeout. ran is false when
// the breaker (or Close) skipped it.
func (b *Bus) do(ctx context.Context, f func(context.Context) error) (ran bool, err error) {
	if b.closed.Load() {
		return false, errBusClosed
	}
	ok, probe := b.brk.begin()
	if !ok {
		return false, nil
	}
	cctx, cancel := b.cmdCtx(ctx)
	defer cancel()
	err = f(cctx)
	b.report(err, probe)
	return true, err
}

// report feeds a command result to the breaker, the counters and the
// state log.
func (b *Bus) report(err error, probe bool) { b.reportN(err, probe, 1) }

// reportN is report for a pipeline in which n commands failed. It returns
// false when the error was only the bus shutting down: that is not an outage
// and is not counted as Failed.
func (b *Bus) reportN(err error, probe bool, n uint64) bool {
	if err == nil {
		b.brk.success()
		b.cmdLog.set(false, nil)
		return true
	}
	if b.closed.Load() && errors.Is(err, client.ErrClosed) {
		b.brk.abandon(probe) // shutting down: not an outage
		return false
	}
	b.failed.Add(n)
	b.lastFail.Store(max(1, int64(time.Since(b.born))))
	b.brk.failure(probe)
	b.cmdLog.set(true, err)
	return true
}

// Allow counts one request against key in a fixed window and reports whether
// it is within limit. key must already include the tenant. When Sider is nil,
// unreachable, slow or erroring it fails open (allowed = true). retryAfter is
// the time left in the current window when the request is refused.
func (b *Bus) Allow(ctx context.Context, key string, limit int, window time.Duration) (allowed bool, retryAfter time.Duration) {
	if b == nil || limit <= 0 || window < time.Millisecond || key == "" {
		return true, 0
	}
	now := time.Now()
	wms := window.Milliseconds()
	idx := now.UnixMilli() / wms
	k := key + ":" + strconv.FormatInt(idx, 10)
	ttl := window + rateSlack
	var count int64
	ran, err := b.do(ctx, func(ctx context.Context) error {
		// SET NX gives a new key its TTL; INCR keeps an existing expiry. The
		// pipeline is not a transaction and INCR is not repeated once sent, so
		// any error fails open rather than guessing.
		p := b.cl.Pipeline()
		set := p.Set(k, []byte("0"), client.SetOptions{NX: true, TTL: ttl})
		incr := p.Incr(k)
		if err := p.Exec(ctx); err != nil {
			return err
		}
		created, _ := set.Result()
		n, err := incr.Result()
		if err != nil {
			return err
		}
		count = n
		if !created && n == 1 {
			// The key existed at SET NX but not at INCR (it expired in
			// between, or was left without a TTL), so INCR may have created it
			// with no expiry. Every key must have a TTL: there is no eviction.
			_, err = b.cl.Expire(ctx, k, ttl)
		}
		return err
	})
	if !ran || err != nil || count <= int64(limit) {
		return true, 0
	}
	retryAfter = time.UnixMilli((idx + 1) * wms).Sub(now)
	if retryAfter < time.Millisecond {
		retryAfter = time.Millisecond
	}
	return false, retryAfter
}

// Ping checks connectivity and the token within the configured timeout.
// It bypasses the breaker (it is how callers probe) but feeds it its result.
// On a nil Bus it returns ErrDisabled.
func (b *Bus) Ping(ctx context.Context) error {
	if b == nil {
		return ErrDisabled
	}
	if b.closed.Load() {
		return errBusClosed
	}
	cctx, cancel := b.cmdCtx(ctx)
	defer cancel()
	err := b.cl.Ping(cctx)
	b.report(err, false)
	return redactErr(err, b.token)
}

// Stats are counters for tests and logs.
type Stats struct {
	Published uint64 // change messages sent
	Dropped   uint64 // changes dropped (queue full, breaker open, closed)
	Failed    uint64 // Sider commands that returned an error (one per change for publishes)
}

// Stats returns a snapshot of the counters.
func (b *Bus) Stats() Stats {
	if b == nil {
		return Stats{}
	}
	return Stats{Published: b.published.Load(), Dropped: b.dropped.Load(), Failed: b.failed.Load()}
}

// Close flushes queued changes until flushFor (500 ms) after it started, then
// closes the client and every subscription. A batch already on the wire when
// Close starts is one pipeline bounded by the command timeout, so Close takes
// at most about max(flushFor, timeout) plus closing the subscriptions. It is
// idempotent and nil-safe.
func (b *Bus) Close() error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		b.closeAt = time.Now()
		close(b.closing)
		<-b.pubDone
		for drained := false; !drained; {
			select {
			case <-b.queue:
				b.dropped.Add(1)
			default:
				drained = true
			}
		}
		b.subsMu.Lock()
		b.subsClosed = true
		subs := make([]*TenantSub, 0, len(b.subs))
		for s := range b.subs {
			subs = append(subs, s)
		}
		b.subsMu.Unlock()
		for _, s := range subs {
			s.Close()
		}
		_ = b.cl.Close()
		_ = b.subCl.Close()
		b.cmdLog.stop()
		b.subLog.stop()
	})
	return nil
}

// Healthy reports whether hints from this process are currently getting
// through. It is false for a nil or closed Bus, while the breaker is tripped
// (from a failure until a command succeeds again, so an outage with no
// traffic stays unhealthy), and for healthFor (5 s) after any command failed
// or timed out, including a Publish. It is true otherwise, including before
// any command has run. Live views treat !Healthy like a dropped subscription
// and poll Postgres; a caller that wants it to recover without other traffic
// should Ping while it is false (Ping bypasses the breaker).
func (b *Bus) Healthy() bool {
	if b == nil || b.closed.Load() || b.brk.tripped() {
		return false
	}
	at := b.lastFail.Load()
	return at == 0 || time.Since(b.born)-time.Duration(at) >= b.healthFor
}
