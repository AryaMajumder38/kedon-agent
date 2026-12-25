package sider

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/sider/sidertest"
)

// slowProxy forwards TCP to upstream and holds every chunk the server sends
// back for the current delay before passing it on, so it looks like a slow
// (high-latency) Sider. Pipelined replies keep their spacing: each chunk is
// due delay after it arrived, not after the previous one was written.
type slowProxy struct {
	ln       net.Listener
	upstream string
	delay    atomic.Int64 // time.Duration

	mu    sync.Mutex
	conns []net.Conn
	done  bool
	wg    sync.WaitGroup
}

func startSlowProxy(t *testing.T, upstream string, delay time.Duration) *slowProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &slowProxy{ln: ln, upstream: upstream}
	p.delay.Store(int64(delay))
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(p.close)
	return p
}

func (p *slowProxy) Addr() string { return p.ln.Addr().String() }

func (p *slowProxy) setDelay(d time.Duration) { p.delay.Store(int64(d)) }

func (p *slowProxy) track(cs ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		for _, c := range cs {
			_ = c.Close()
		}
		return false
	}
	p.conns = append(p.conns, cs...)
	return true
}

func (p *slowProxy) accept() {
	defer p.wg.Done()
	for {
		down, err := p.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = down.Close()
			continue
		}
		if !p.track(down, up) {
			return
		}
		p.wg.Add(2)
		go func() { // requests: straight through
			defer p.wg.Done()
			buf := make([]byte, 32<<10)
			for {
				n, err := down.Read(buf)
				if n > 0 {
					if _, werr := up.Write(buf[:n]); werr != nil {
						break
					}
				}
				if err != nil {
					break
				}
			}
			_ = up.Close()
		}()
		go p.delayed(up, down)
	}
}

type chunk struct {
	b  []byte
	at time.Time
}

func (p *slowProxy) delayed(src, dst net.Conn) {
	defer p.wg.Done()
	q := make(chan chunk, 4096)
	var w sync.WaitGroup
	w.Add(1)
	go func() {
		defer w.Done()
		defer dst.Close()
		for c := range q {
			time.Sleep(time.Until(c.at))
			if _, err := dst.Write(c.b); err != nil {
				for range q { // drain so the reader never blocks
				}
				return
			}
		}
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			q <- chunk{b: append([]byte(nil), buf[:n]...), at: time.Now().Add(time.Duration(p.delay.Load()))}
		}
		if err != nil {
			break
		}
	}
	close(q)
	w.Wait()
}

func (p *slowProxy) close() {
	_ = p.ln.Close()
	p.mu.Lock()
	p.done = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

// Review #6: a batch already in progress used to publish every tenant one
// after another with the full timeout, so Close waited N x RTT (6 s for 60
// tenants behind a 100 ms link). A batch is now one pipeline.
func TestIntegrationCloseDoesNotWaitForBatch(t *testing.T) {
	srv := sidertest.Start(t)
	px := startSlowProxy(t, srv.Addr, 0)
	b, _ := newTestBus(t, px.Addr(), srv.Token)
	ctx := context.Background()
	// Warm a connection before slowing the link: AUTH plus PING over a 100 ms
	// link would leave only 50 ms of the 250 ms command timeout to spare.
	if err := b.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	px.setDelay(100 * time.Millisecond)
	// The first change starts a batch of one; the other 60 queue behind it and
	// form the next batch, which is in flight when Close starts.
	b.Changed(ctx, changes.Change{Tenant: "first", AllSessions: true})
	time.Sleep(30 * time.Millisecond)
	const n = 60
	for i := range n {
		b.Changed(ctx, changes.Change{Tenant: "tenant-" + strconv.Itoa(i), AllSessions: true})
	}
	time.Sleep(150 * time.Millisecond)
	start := time.Now()
	_ = b.Close()
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close took %v with %d tenants queued behind a 100ms link", d, n)
	}
	st := b.Stats()
	if st.Published+st.Dropped+st.Failed != n+1 || st.Failed != 0 {
		t.Fatalf("stats %+v: want every change counted once and none failed", st)
	}
	if st.Published != n+1 {
		t.Fatalf("stats %+v: the in-flight batch should have been delivered", st)
	}
}

// A batch of many tenants costs one round trip in normal running too.
func TestIntegrationBatchIsOneRoundTrip(t *testing.T) {
	srv := sidertest.Start(t)
	px := startSlowProxy(t, srv.Addr, 0)
	b, _ := newTestBus(t, px.Addr(), srv.Token)
	ctx := context.Background()
	if err := b.Ping(ctx); err != nil { // warm a connection, then slow the link
		t.Fatalf("Ping: %v", err)
	}
	px.setDelay(100 * time.Millisecond)
	b.Changed(ctx, changes.Change{Tenant: "first", AllSessions: true})
	time.Sleep(30 * time.Millisecond)
	const n = 200
	for i := range n {
		b.Changed(ctx, changes.Change{Tenant: "tenant-" + strconv.Itoa(i), AllSessions: true})
	}
	deadline := time.Now().Add(time.Second)
	for b.Stats().Published < n+1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := b.Stats(); st.Published != n+1 || st.Failed != 0 || st.Dropped != 0 {
		t.Fatalf("stats %+v after 1s, want %d published", st, n+1)
	}
}

// Review #5: Healthy must turn false when Publish times out (here behind a
// link slower than the 250 ms command timeout) even though nothing else
// noticed, and recover once a command succeeds and the window has passed.
func TestIntegrationHealthyFollowsPublishTimeouts(t *testing.T) {
	srv := sidertest.Start(t)
	px := startSlowProxy(t, srv.Addr, 0)
	b, _ := newTestBus(t, px.Addr(), srv.Token)
	b.healthFor = time.Second // shorter than the 5 s default to keep the test quick
	ctx := context.Background()
	if !b.Healthy() {
		t.Fatal("unhealthy before any command")
	}
	if err := b.Ping(ctx); err != nil { // the pooled connection Publish will reuse
		t.Fatalf("Ping: %v", err)
	}
	if !b.Healthy() {
		t.Fatal("unhealthy after a good Ping")
	}

	px.setDelay(400 * time.Millisecond)
	b.Changed(ctx, changes.Change{Tenant: "t1", AllSessions: true})
	deadline := time.Now().Add(defaultTimeout + 300*time.Millisecond)
	for b.Healthy() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	failedAt := time.Now()
	if b.Healthy() {
		t.Fatalf("still healthy after a Publish timed out; stats %+v", b.Stats())
	}
	if st := b.Stats(); st.Failed != 1 || st.Published != 0 {
		t.Fatalf("stats %+v, want one failed publish", st)
	}

	px.setDelay(0)
	time.Sleep(breakerMin + 50*time.Millisecond)
	if b.Healthy() {
		t.Fatal("healthy again with no successful command since the failure")
	}
	if err := b.Ping(ctx); err != nil {
		t.Fatalf("Ping after the link recovered: %v", err)
	}
	if d := time.Since(failedAt); d < b.healthFor-100*time.Millisecond && b.Healthy() {
		t.Fatalf("healthy %v after the failure, inside the %v window", d, b.healthFor)
	}
	deadline = failedAt.Add(b.healthFor + 500*time.Millisecond)
	for !b.Healthy() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !b.Healthy() {
		t.Fatal("not healthy after a success and the window")
	}
	b.Changed(ctx, changes.Change{Tenant: "t1", AllSessions: true})
	deadline = time.Now().Add(time.Second)
	for b.Stats().Published == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := b.Stats(); st.Published != 1 {
		t.Fatalf("stats %+v after recovery", st)
	}
	if !b.Healthy() {
		t.Fatal("unhealthy after a good publish")
	}
	_ = b.Close()
	if b.Healthy() {
		t.Fatal("healthy after Close")
	}
}

func TestHealthyWithoutSider(t *testing.T) {
	var nilBus *Bus
	if nilBus.Healthy() {
		t.Fatal("nil Bus reported healthy")
	}
	log, _ := newLogCapture()
	b, err := New(Options{Addr: "127.0.0.1:1", Timeout: 50 * time.Millisecond, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if b.healthFor != 5*time.Second {
		t.Fatalf("default window %v, want 5s", b.healthFor)
	}
	if !b.Healthy() {
		t.Fatal("unhealthy before any command ran")
	}
	if err := b.Ping(context.Background()); err == nil || errors.Is(err, ErrDisabled) {
		t.Fatalf("Ping to a closed port: %v", err)
	}
	if b.Healthy() {
		t.Fatal("healthy right after a failed command")
	}
	// Past the breaker backoff and a short window, but nothing has succeeded:
	// still unhealthy.
	b.healthFor = 100 * time.Millisecond
	time.Sleep(breakerMin + 100*time.Millisecond)
	if b.Healthy() {
		t.Fatal("healthy with no success since the failure")
	}
}
