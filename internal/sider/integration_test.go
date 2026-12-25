package sider

import (
	"context"
	"log/slog"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/sider/sidertest"
)

// Integration tests run against a real Sider 2.2.0 binary ($SIDER_BIN or
// "sider" on $PATH) and skip when none is available.

func newTestBus(t *testing.T, addr, token string) (*Bus, *logCapture) {
	t.Helper()
	log, h := newLogCapture()
	b, err := New(Options{Addr: addr, Token: token, Logger: log, Process: "test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, h
}

// rawClient is a plain Sider client for checking what the bus wrote.
func rawClient(t *testing.T, srv *sidertest.Server) *client.Client {
	t.Helper()
	c, err := client.New(client.Options{Addr: srv.Addr, Token: srv.Token})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func waitKind(t *testing.T, s *TenantSub, kind EventKind, within time.Duration) Event {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case e, ok := <-s.Events():
			if !ok {
				t.Fatalf("events closed while waiting for kind %v", kind)
			}
			if e.Kind == kind {
				return e
			}
		case <-deadline:
			t.Fatalf("no event of kind %v within %v", kind, within)
		}
	}
}

func noChange(t *testing.T, s *TenantSub, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case e := <-s.Events():
			if e.Kind == EventChange {
				t.Fatalf("unexpected change %+v", e.Change)
			}
		case <-deadline:
			return
		}
	}
}

func TestIntegrationPubSubTenantIsolation(t *testing.T) {
	srv := sidertest.Start(t)
	api, _ := newTestBus(t, srv.Addr, srv.Token)    // subscribes
	worker, _ := newTestBus(t, srv.Addr, srv.Token) // publishes, as another process would
	ctx := context.Background()
	if err := worker.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	const tA, tB = "11111111-AAAA-1111-1111-111111111111", "22222222-bbbb-2222-2222-222222222222"
	subA, err := api.SubscribeTenant(ctx, tA)
	if err != nil {
		t.Fatal(err)
	}
	subB, err := api.SubscribeTenant(ctx, tB)
	if err != nil {
		t.Fatal(err)
	}
	waitKind(t, subA, EventResync, 5*time.Second)
	waitKind(t, subB, EventResync, 5*time.Second)

	worker.Changed(ctx, changes.Change{Tenant: tA, Sessions: []string{"agent:a:1"}})
	e := waitKind(t, subA, EventChange, 2*time.Second)
	if e.Change.Tenant != changes.TenantKey(tA) || !slices.Equal(e.Change.Sessions, []string{"agent:a:1"}) || e.Change.AllSessions {
		t.Fatalf("A got %+v", e.Change)
	}
	noChange(t, subB, 300*time.Millisecond)

	worker.Changed(ctx, changes.Change{Tenant: strings.ToUpper(tB), AllSessions: true})
	e = waitKind(t, subB, EventChange, 2*time.Second)
	if e.Change.Tenant != changes.TenantKey(tB) || !e.Change.AllSessions {
		t.Fatalf("B got %+v", e.Change)
	}
	noChange(t, subA, 300*time.Millisecond)

	// A burst is merged per tenant and still delivered.
	for i := range 100 {
		worker.Changed(ctx, changes.Change{Tenant: tA, Sessions: []string{"agent:a:" + strconv.Itoa(i%5)}})
	}
	seen := map[string]bool{}
	deadline := time.After(3 * time.Second)
	for len(seen) < 5 {
		select {
		case e := <-subA.Events():
			for _, s := range e.Change.Sessions {
				seen[s] = true
			}
		case <-deadline:
			t.Fatalf("burst: saw %v", seen)
		}
	}
	noChange(t, subB, 200*time.Millisecond)

	// A payload that is not a change is still a hint (all sessions).
	raw := rawClient(t, srv)
	if _, err := raw.Publish(ctx, changes.Channel(tA), []byte("garbage")); err != nil {
		t.Fatal(err)
	}
	deadline = time.After(2 * time.Second)
	for got := false; !got; { // skip leftovers of the burst
		select {
		case e := <-subA.Events():
			got = e.Kind == EventChange && e.Change.AllSessions
		case <-deadline:
			t.Fatal("garbage payload produced no all-sessions change")
		}
	}
	if st := worker.Stats(); st.Published == 0 || st.Failed != 0 {
		t.Fatalf("worker stats %+v", st)
	}
}

func TestIntegrationWrongToken(t *testing.T) {
	srv := sidertest.Start(t)
	const wrong = "wrong-token-0123456789abcdef"
	b, h := newTestBus(t, srv.Addr, wrong)
	ctx := context.Background()
	if err := b.Ping(ctx); err == nil {
		t.Fatal("Ping succeeded with a wrong token")
	} else if strings.Contains(err.Error(), wrong) {
		t.Fatal("token in error")
	}
	start := time.Now()
	for range 1000 {
		b.Changed(ctx, changes.Change{Tenant: "t1"})
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("Changed blocked: %v", d)
	}
	if ok, _ := b.Allow(ctx, "sutr:rl:t1:llm", 1, time.Minute); !ok {
		t.Fatal("Allow refused with a wrong token (must fail open)")
	}
	time.Sleep(300 * time.Millisecond)
	st := b.Stats()
	if st.Published != 0 || st.Dropped == 0 || st.Failed == 0 {
		t.Fatalf("stats %+v", st)
	}
	if w := h.count(slog.LevelWarn); w != 1 {
		t.Fatalf("warn lines = %d, want 1:\n%s", w, h.all())
	}
	if !strings.Contains(h.all(), "class=auth") {
		t.Fatalf("no auth class in log:\n%s", h.all())
	}
	if strings.Contains(h.all(), wrong) || strings.Contains(h.all(), srv.Token) {
		t.Fatal("token logged")
	}
}

func TestIntegrationAllow(t *testing.T) {
	srv := sidertest.Start(t)
	b, _ := newTestBus(t, srv.Addr, srv.Token)
	raw := rawClient(t, srv)
	ctx := context.Background()
	const window = time.Hour // one window for the whole test
	keyA, keyB := "sutr:rl:tenant-a:llm", "sutr:rl:tenant-b:llm"
	for i := range 3 {
		if ok, _ := b.Allow(ctx, keyA, 3, window); !ok {
			t.Fatalf("request %d refused", i+1)
		}
	}
	ok, retry := b.Allow(ctx, keyA, 3, window)
	if ok {
		t.Fatal("4th request allowed with limit 3")
	}
	if retry <= 0 || retry > window {
		t.Fatalf("retryAfter = %v", retry)
	}
	if ok, _ := b.Allow(ctx, keyB, 3, window); !ok {
		t.Fatal("other key refused: keys not isolated")
	}
	if ok, _ := b.Allow(ctx, keyA, 0, window); !ok {
		t.Fatal("limit 0 must allow")
	}
	// Every key the bus wrote has a TTL within window+slack.
	n := 0
	for k, err := range raw.Scan(ctx, "sutr:rl:") {
		if err != nil {
			t.Fatal(err)
		}
		n++
		ttl, err := raw.TTL(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if ttl <= 0 || ttl > window+rateSlack {
			t.Fatalf("key %s ttl %v", k, ttl)
		}
	}
	if n != 2 {
		t.Fatalf("rate keys = %d, want 2", n)
	}

	// A short window rolls over.
	short := 300 * time.Millisecond
	for {
		if ok, _ := b.Allow(ctx, "sutr:rl:tenant-c:inbox", 1, short); !ok {
			break
		}
	}
	time.Sleep(short + 10*time.Millisecond)
	if ok, _ := b.Allow(ctx, "sutr:rl:tenant-c:inbox", 1, short); !ok {
		t.Fatal("refused in the next window")
	}
}

// If INCR finds no key although SET NX saw one (it expired in between, or a
// key was left without a TTL), the bus gives the key a TTL.
func TestIntegrationAllowRepairsMissingTTL(t *testing.T) {
	srv := sidertest.Start(t)
	b, _ := newTestBus(t, srv.Addr, srv.Token)
	raw := rawClient(t, srv)
	ctx := context.Background()
	const window = time.Hour
	idx := time.Now().UnixMilli() / window.Milliseconds()
	k := "sutr:rl:tenant-x:llm:" + strconv.FormatInt(idx, 10)
	if _, err := raw.Set(ctx, k, []byte("0"), client.SetOptions{}); err != nil { // no TTL
		t.Fatal(err)
	}
	if ttl, _ := raw.TTL(ctx, k); ttl != client.NoExpiry {
		t.Fatalf("setup ttl %v", ttl)
	}
	if ok, _ := b.Allow(ctx, "sutr:rl:tenant-x:llm", 5, window); !ok {
		t.Fatal("refused")
	}
	ttl, err := raw.TTL(ctx, k)
	if err != nil || ttl <= 0 || ttl > window+rateSlack {
		t.Fatalf("ttl after Allow = %v, %v", ttl, err)
	}
}

func TestIntegrationKillAndRestart(t *testing.T) {
	srv := sidertest.Start(t)
	b, _ := newTestBus(t, srv.Addr, srv.Token)
	ctx := context.Background()
	sub, err := b.SubscribeTenant(ctx, "tenant-k")
	if err != nil {
		t.Fatal(err)
	}
	waitKind(t, sub, EventResync, 5*time.Second)
	b.Changed(ctx, changes.Change{Tenant: "tenant-k"})
	waitKind(t, sub, EventChange, 2*time.Second)

	srv.Stop() // SIGKILL
	waitKind(t, sub, EventDown, 5*time.Second)
	// While down: nothing blocks, requests are allowed.
	start := time.Now()
	for range 200 {
		b.Changed(ctx, changes.Change{Tenant: "tenant-k"})
		if ok, _ := b.Allow(ctx, "sutr:rl:tenant-k:llm", 1, time.Minute); !ok {
			t.Fatal("refused while Sider is down")
		}
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("calls while down took %v", d)
	}

	srv.Restart()
	waitKind(t, sub, EventResync, 15*time.Second)
	// The breaker may still be open from the outage; within its backoff
	// publishes resume.
	deadline := time.Now().Add(10 * time.Second)
	for {
		b.Changed(ctx, changes.Change{Tenant: "tenant-k", Sessions: []string{"wf-after"}})
		select {
		case e := <-sub.Events():
			if e.Kind == EventChange && slices.Contains(e.Change.Sessions, "wf-after") {
				return
			}
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("no change delivered after restart; stats %+v", b.Stats())
		}
	}
}

func TestIntegrationGoroutinesReturnAfterClose(t *testing.T) {
	srv := sidertest.Start(t)
	base := runtime.NumGoroutine()
	log, _ := newLogCapture()
	b, err := New(Options{Addr: srv.Addr, Token: srv.Token, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var subs []*TenantSub
	for i := range 20 {
		s, err := b.SubscribeTenant(ctx, "tenant-"+strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s)
	}
	for _, s := range subs {
		waitKind(t, s, EventResync, 5*time.Second)
	}
	for i := range 200 {
		b.Changed(ctx, changes.Change{Tenant: "tenant-" + strconv.Itoa(i%20)})
		b.Allow(ctx, "sutr:rl:tenant-"+strconv.Itoa(i%20)+":llm", 100, time.Minute)
	}
	subs[0].Close() // one closed early, the rest by Bus.Close
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for _, s := range subs {
		for range s.Events() {
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= base {
			break
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("goroutines %d > baseline %d after Close:\n%s", n, base, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(20 * time.Millisecond)
	}
	if st := b.Stats(); st.Published == 0 {
		t.Fatalf("stats %+v", st)
	}
}

// An empty token against a Sider that requires one (the compose setup reached
// through 127.0.0.1) gets NOAUTH replies. That must be logged once, as an
// auth problem, and every call must still fail open.
func TestIntegrationEmptyTokenIsAuthClass(t *testing.T) {
	srv := sidertest.Start(t)
	b, h := newTestBus(t, srv.Addr, "")
	ctx := context.Background()
	if err := b.Ping(ctx); err == nil {
		t.Fatal("Ping succeeded without a token")
	}
	if ok, _ := b.Allow(ctx, "sutr:rl:t1:llm", 1, time.Minute); !ok {
		t.Fatal("Allow refused without a token (must fail open)")
	}
	time.Sleep(300 * time.Millisecond)
	if w := h.count(slog.LevelWarn); w != 1 {
		t.Fatalf("warn lines = %d, want 1:\n%s", w, h.all())
	}
	if !strings.Contains(h.all(), "class=auth") {
		t.Fatalf("NOAUTH not classed as auth:\n%s", h.all())
	}
	if strings.Contains(h.all(), srv.Token) {
		t.Fatal("token logged")
	}
}
