package sider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// logCapture is a slog handler that records every line (attrs included) as
// text, for counting state-change logs and checking that no token leaks.
type logCapture struct {
	mu    *sync.Mutex
	lines *[]string
	level *[]slog.Level
	pre   string
}

func newLogCapture() (*slog.Logger, *logCapture) {
	h := &logCapture{mu: &sync.Mutex{}, lines: new([]string), level: new([]slog.Level)}
	return slog.New(h), h
}

func (h *logCapture) Enabled(context.Context, slog.Level) bool { return true }
func (h *logCapture) Handle(_ context.Context, r slog.Record) error {
	var sb strings.Builder
	sb.WriteString(r.Message)
	sb.WriteString(h.pre)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&sb, " %s=%v", a.Key, a.Value)
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.lines = append(*h.lines, sb.String())
	*h.level = append(*h.level, r.Level)
	return nil
}
func (h *logCapture) WithAttrs(as []slog.Attr) slog.Handler {
	c := *h
	for _, a := range as {
		c.pre += fmt.Sprintf(" %s=%v", a.Key, a.Value)
	}
	return &c
}
func (h *logCapture) WithGroup(string) slog.Handler { return h }

func (h *logCapture) count(l slog.Level) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, x := range *h.level {
		if x == l {
			n++
		}
	}
	return n
}

func (h *logCapture) all() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(*h.lines, "\n")
}

func TestNilBusIsNoOp(t *testing.T) {
	var b *Bus
	ctx := context.Background()
	if b.Enabled() {
		t.Fatal("nil bus enabled")
	}
	b.Changed(ctx, changes.Change{Tenant: "t1"})
	if ok, ra := b.Allow(ctx, "k", 1, time.Minute); !ok || ra != 0 {
		t.Fatalf("Allow = %v %v", ok, ra)
	}
	if err := b.Ping(ctx); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Ping = %v", err)
	}
	if s, err := b.SubscribeTenant(ctx, "t1"); s != nil || !errors.Is(err, ErrDisabled) {
		t.Fatalf("SubscribeTenant = %v %v", s, err)
	}
	if b.Stats() != (Stats{}) {
		t.Fatal("stats")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	var s *TenantSub
	if s.Events() != nil {
		t.Fatal("nil sub events")
	}
	s.Close()
}

func TestNewAddressRules(t *testing.T) {
	cases := []struct {
		addr, token string
		want        error // nil, ErrInsecure, or errAny
	}{
		{"127.0.0.1:4000", "", nil},
		{"127.9.8.7:4000", "", nil},
		{"localhost:4000", "", nil},
		{"LOCALHOST:4000", "", nil},
		{"[::1]:4000", "", nil},
		{"sider:4000", "", ErrInsecure},
		{"sider:4000", "tok", nil},
		{"10.0.0.5:4000", "", ErrInsecure},
		{"0.0.0.0:4000", "", ErrInsecure},
		{"[::]:4000", "", ErrInsecure},
		{"[2001:db8::1]:4000", "tok", nil},
		{"sider", "tok", errAny},
		{":4000", "tok", errAny},
		{"sider:notaport", "tok", errAny},
		{"sider:0", "tok", errAny},
	}
	for _, c := range cases {
		b, err := New(Options{Addr: c.addr, Token: c.token})
		switch {
		case c.want == nil && err != nil:
			t.Errorf("%q token=%v: unexpected error %v", c.addr, c.token != "", err)
		case c.want == ErrInsecure && !errors.Is(err, ErrInsecure):
			t.Errorf("%q token=%v: err = %v, want ErrInsecure", c.addr, c.token != "", err)
		case c.want == errAny && (err == nil || errors.Is(err, ErrInsecure)):
			t.Errorf("%q: err = %v, want an address error", c.addr, err)
		}
		if (err == nil) != (b != nil) {
			t.Errorf("%q: bus %v with err %v", c.addr, b, err)
		}
		_ = b.Close()
	}
	if b, err := New(Options{}); b != nil || err != nil {
		t.Fatalf("empty addr: %v %v", b, err)
	}
}

var errAny = errors.New("any error")

func TestErrorsNeverContainToken(t *testing.T) {
	const tok = "tok-SECRET-0123456789"
	err := redactErr(fmt.Errorf("wrapped %w: %s", context.DeadlineExceeded, tok), tok)
	if strings.Contains(err.Error(), tok) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("redactErr = %v", err)
	}
}

func TestChangedNeverBlocks(t *testing.T) {
	log, _ := newLogCapture()
	b, err := New(Options{Addr: "127.0.0.1:1", Timeout: 50 * time.Millisecond, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	const n = 200_000
	start := time.Now()
	for i := range n {
		b.Changed(context.Background(), changes.Change{Tenant: fmt.Sprintf("T%d", i%50), Sessions: []string{"wf"}})
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("%d Changed calls took %v", n, d)
	}
	// Changed with a cancelled context must not block either.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.Changed(ctx, changes.Change{Tenant: "t"})

	deadline := time.Now().Add(2 * time.Second)
	for b.Stats().Dropped == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	st := b.Stats()
	if st.Dropped == 0 || st.Published != 0 {
		t.Fatalf("stats = %+v", st)
	}
	start = time.Now()
	_ = b.Close()
	if d := time.Since(start); d > 1500*time.Millisecond {
		t.Fatalf("Close took %v", d)
	}
	b.Changed(context.Background(), changes.Change{Tenant: "t"}) // after Close: dropped, no panic
	_ = b.Close()
}

func TestAllowFailsOpenAndBreakerSkips(t *testing.T) {
	log, _ := newLogCapture()
	b, err := New(Options{Addr: "127.0.0.1:1", Timeout: 100 * time.Millisecond, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	start := time.Now()
	if ok, _ := b.Allow(context.Background(), "sutr:rl:t:llm", 1, time.Minute); !ok {
		t.Fatal("refused while Sider is unreachable")
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("first Allow took %v", d)
	}
	if f := b.Stats().Failed; f != 1 {
		t.Fatalf("Failed = %d", f)
	}
	start = time.Now()
	for range 100 {
		if ok, _ := b.Allow(context.Background(), "sutr:rl:t:llm", 1, time.Minute); !ok {
			t.Fatal("refused while breaker open")
		}
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("100 Allow calls with breaker open took %v", d)
	}
	if f := b.Stats().Failed; f != 1 {
		t.Fatalf("breaker did not skip the network: Failed = %d", f)
	}
	// After the backoff, one probe goes out again.
	time.Sleep(breakerMin + 50*time.Millisecond)
	b.Allow(context.Background(), "sutr:rl:t:llm", 1, time.Minute)
	if f := b.Stats().Failed; f != 2 {
		t.Fatalf("no probe after backoff: Failed = %d", f)
	}
}

// A server that accepts TCP but never answers (a hung or blackholed Sider)
// costs one timeout, then nothing while the breaker is open.
func TestAllowFailsOpenOnSilentServer(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c) // hold open, never reply
			mu.Unlock()
		}
	}()
	defer func() {
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	}()
	log, _ := newLogCapture()
	b, err := New(Options{Addr: l.Addr().String(), Timeout: 100 * time.Millisecond, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	start := time.Now()
	if ok, _ := b.Allow(context.Background(), "k", 1, time.Minute); !ok {
		t.Fatal("refused")
	}
	d := time.Since(start)
	if d > 400*time.Millisecond {
		t.Fatalf("Allow against a silent server took %v", d)
	}
	start = time.Now()
	b.Allow(context.Background(), "k", 1, time.Minute)
	if err := b.Ping(context.Background()); err == nil {
		t.Fatal("Ping succeeded against a silent server")
	}
	if d := time.Since(start); d > 400*time.Millisecond {
		t.Fatalf("second call took %v", d)
	}
}

func TestLogsStateOnceAndNeverToken(t *testing.T) {
	const tok = "tok-SECRET-0123456789"
	log, h := newLogCapture()
	b, err := New(Options{Addr: "127.0.0.1:1", Token: tok, Timeout: 50 * time.Millisecond, Logger: log, Process: "api"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	end := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(end) {
		b.Changed(ctx, changes.Change{Tenant: "t"})
		b.Allow(ctx, "k", 1, time.Minute)
		_ = b.Ping(ctx)
		time.Sleep(5 * time.Millisecond)
	}
	_ = b.Close()
	if w := h.count(slog.LevelWarn); w != 1 {
		t.Fatalf("warn lines = %d, want 1:\n%s", w, h.all())
	}
	if strings.Contains(h.all(), tok) {
		t.Fatal("token logged")
	}
	if !strings.Contains(h.all(), "class=refused") || !strings.Contains(h.all(), "process=api") {
		t.Fatalf("log lacks class/process:\n%s", h.all())
	}
}

func TestStateLogRateLimitsAndCatchesUp(t *testing.T) {
	var mu sync.Mutex
	var got []bool
	s := &stateLog{every: 100 * time.Millisecond, emit: func(down bool, _ int, _ error) {
		mu.Lock()
		got = append(got, down)
		mu.Unlock()
	}}
	s.set(false, nil) // healthy at start: nothing
	for range 50 {    // flapping inside the quiet period
		s.set(true, errors.New("x"))
		s.set(false, nil)
	}
	mu.Lock()
	if len(got) != 1 || !got[0] {
		t.Fatalf("after flapping: %v", got)
	}
	mu.Unlock()
	time.Sleep(200 * time.Millisecond) // the final "up" is logged when the period ends
	mu.Lock()
	if len(got) != 2 || got[1] {
		t.Fatalf("after quiet period: %v", got)
	}
	mu.Unlock()

	// Counting members: down while any is down.
	s2 := &stateLog{every: time.Hour, emit: func(down bool, n int, _ error) {
		mu.Lock()
		got = append(got, down)
		mu.Unlock()
	}}
	got = nil
	s2.members(1, 0, errors.New("x"))
	s2.members(1, 0, errors.New("x"))
	s2.members(-1, 1, nil)
	s2.members(-1, 1, nil)
	s2.stop()
	if len(got) != 1 || !got[0] {
		t.Fatalf("members: %v", got)
	}
}

func TestBreakerBackoff(t *testing.T) {
	var k breaker
	if ok, probe := k.begin(); !ok || probe {
		t.Fatal("closed breaker must allow without probe")
	}
	k.failure(false)
	if !k.open() {
		t.Fatal("not open after failure")
	}
	if ok, _ := k.begin(); ok {
		t.Fatal("allowed while open")
	}
	k.failure(false) // concurrent in-flight failure: no escalation
	if k.backoff != breakerMin {
		t.Fatalf("backoff = %v", k.backoff)
	}
	k.openUntil = time.Now().Add(-time.Millisecond)
	ok, probe := k.begin()
	if !ok || !probe {
		t.Fatal("no probe after backoff")
	}
	if ok, _ := k.begin(); ok {
		t.Fatal("second caller allowed while probing")
	}
	k.failure(true)
	if k.backoff != 2*breakerMin {
		t.Fatalf("backoff = %v", k.backoff)
	}
	for range 10 {
		k.openUntil = time.Now().Add(-time.Millisecond)
		_, probe := k.begin()
		k.failure(probe)
	}
	if k.backoff != breakerMax {
		t.Fatalf("backoff = %v, want max", k.backoff)
	}
	k.success()
	if k.open() {
		t.Fatal("open after success")
	}
}

func TestRelayCoalescesSlowConsumer(t *testing.T) {
	in := make(chan client.Message) // unbuffered: every send waits for relay
	out := make(chan Event, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var downs, ups int
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay(ctx, "t1", in, out, func(down bool, _ error) {
			if down {
				downs++
			} else {
				ups++
			}
		})
	}()
	send := func(m client.Message) {
		t.Helper()
		select {
		case in <- m:
		case <-time.After(time.Second):
			t.Fatal("relay stalled the client's read loop")
		}
	}
	send(client.Message{Kind: client.KindResync})
	const n = 500
	for i := range n {
		send(client.Message{Kind: client.KindMessage, Payload: changes.Encode(changes.Change{Sessions: []string{fmt.Sprint("s", i%20)}})})
	}
	// Nobody read out. Drain now: Resync first, then changes; the union of
	// sessions must cover all 20.
	seen := map[string]bool{}
	first := true
	drain := func() {
		for {
			select {
			case e := <-out:
				if first {
					if e.Kind != EventResync {
						t.Fatalf("first event %v", e.Kind)
					}
					first = false
					continue
				}
				if e.Kind != EventChange || e.Change.Tenant != "t1" {
					t.Fatalf("event %+v", e)
				}
				for _, s := range e.Change.Sessions {
					seen[s] = true
				}
			case <-time.After(100 * time.Millisecond):
				return
			}
		}
	}
	drain()
	if len(seen) != 20 {
		t.Fatalf("sessions seen %d, want 20", len(seen))
	}

	// Bad payload: still a hint, for all sessions.
	send(client.Message{Kind: client.KindMessage, Payload: []byte("{not json")})
	select {
	case e := <-out:
		if e.Kind != EventChange || !e.Change.AllSessions || e.Change.Tenant != "t1" {
			t.Fatalf("bad payload event %+v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("no event for bad payload")
	}

	// Fill out, then Down: pending changes are superseded by Down.
	for range 10 {
		send(client.Message{Kind: client.KindMessage, Payload: changes.Encode(changes.Change{Sessions: []string{"x"}})})
	}
	send(client.Message{Kind: client.KindDown, Err: errors.New("gone")})
	var kinds []EventKind
	for {
		select {
		case e := <-out:
			kinds = append(kinds, e.Kind)
			continue
		case <-time.After(100 * time.Millisecond):
		}
		break
	}
	if len(kinds) == 0 || kinds[len(kinds)-1] != EventDown || len(kinds) > cap(out)+2 {
		t.Fatalf("kinds after down = %v", kinds)
	}
	if downs != 1 || ups != 1 {
		t.Fatalf("onState downs=%d ups=%d", downs, ups)
	}
	close(in)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not return when input closed")
	}
}

func TestRelayStopsOnContext(t *testing.T) {
	in := make(chan client.Message)
	out := make(chan Event) // never read
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		relay(ctx, "t", in, out, func(bool, error) {})
		close(done)
	}()
	in <- client.Message{Kind: client.KindResync}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay ignored ctx")
	}
}

func TestSubscribeAfterCloseAndSubCloseIdempotent(t *testing.T) {
	log, _ := newLogCapture()
	b, err := New(Options{Addr: "127.0.0.1:1", Timeout: 50 * time.Millisecond, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.SubscribeTenant(context.Background(), " "); err == nil {
		t.Fatal("empty tenant accepted")
	}
	s, err := b.SubscribeTenant(context.Background(), "T1")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-s.Events():
		if e.Kind != EventDown {
			t.Fatalf("first event %v, want EventDown", e.Kind)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no EventDown from unreachable server")
	}
	s.Close()
	s.Close()
	if _, ok := <-s.Events(); ok {
		t.Fatal("events not closed")
	}
	s2, err := b.SubscribeTenant(context.Background(), "T2")
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Close()
	for range s2.Events() { // closed by Bus.Close
	}
	if _, err := b.SubscribeTenant(context.Background(), "T3"); err == nil {
		t.Fatal("subscribe after Close")
	}
	if err := b.Ping(context.Background()); err == nil {
		t.Fatal("Ping after Close")
	}
	if ok, _ := b.Allow(context.Background(), "k", 1, time.Minute); !ok {
		t.Fatal("Allow after Close refused")
	}
}

// Review rounds 2-4: the subscription state line must never report a
// recovery that did not happen, and must never lose one that did. Each case
// is a sequence of member changes (dDown, dLive) and the lines expected.
func TestStateLogSubscriptionMembers(t *testing.T) {
	type step struct{ dDown, dLive int }
	cases := []struct {
		name  string
		steps []step
		want  []bool
	}{
		{"closed while down is not a recovery", []step{{1, 0}, {-1, 0}}, []bool{true}},
		{"new sub live after all closed while down", []step{{1, 0}, {-1, 0}, {0, 1}}, []bool{true, false}},
		{"last down sub closed while another is live", []step{{1, 0}, {1, 0}, {-1, 1}, {-1, 0}}, []bool{true, false}},
		{"recovery pending, other sub down then closed", []step{{1, -0}, {-1, 1}, {1, 0}, {-1, 0}}, []bool{true, false}},
		{"live sub goes down, resyncs", []step{{0, 1}, {1, -1}, {-1, 1}}, []bool{true, false}},
		{"live sub closed: nothing", []step{{0, 1}, {0, -1}}, nil},
		{"still down through a second outage", []step{{1, 0}, {-1, 0}, {1, 0}, {-1, 1}}, []bool{true, false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var got []bool
			s := &stateLog{every: 20 * time.Millisecond, emit: func(down bool, _ int, _ error) {
				mu.Lock()
				got = append(got, down)
				mu.Unlock()
			}}
			for _, st := range tc.steps {
				var err error
				if st.dDown > 0 {
					err = errors.New("refused")
				}
				s.members(st.dDown, st.dLive, err)
			}
			time.Sleep(100 * time.Millisecond) // let rate-limited lines flush
			s.stop()
			mu.Lock()
			defer mu.Unlock()
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("lines %v, want %v", got, tc.want)
			}
		})
	}
}

// Review round 5: a held "down" line flushed after its subscription closed
// must not report subscriptions_down=0.
func TestStateLogHeldDownLineKeepsCount(t *testing.T) {
	type line struct {
		down bool
		n    int
	}
	var mu sync.Mutex
	var got []line
	s := &stateLog{every: 50 * time.Millisecond, emit: func(down bool, n int, _ error) {
		mu.Lock()
		got = append(got, line{down, n})
		mu.Unlock()
	}}
	err := errors.New("refused")
	s.members(0, 1, nil)  // A live
	s.members(1, -1, err) // A down: logged at once
	s.members(-1, 1, nil) // A resyncs: "up" held, then logged
	time.Sleep(80 * time.Millisecond)
	s.members(1, -1, err) // A down again inside the quiet period: held
	s.members(-1, 0, nil) // A closed while still down
	time.Sleep(120 * time.Millisecond)
	s.stop()
	mu.Lock()
	defer mu.Unlock()
	for _, l := range got {
		if l.down && l.n < 1 {
			t.Fatalf("down line with count %d: %v", l.n, got)
		}
	}
	if len(got) != 3 || !got[2].down {
		t.Fatalf("lines %v, want down, up, down", got)
	}
}

// Review round 6: an outage that collapsed unlogged inside the quiet period
// must not inflate the count of a later, smaller outage.
func TestStateLogPeakForgottenAfterUnloggedBlip(t *testing.T) {
	type line struct {
		down bool
		n    int
	}
	var mu sync.Mutex
	var got []line
	s := &stateLog{every: 50 * time.Millisecond, emit: func(down bool, n int, _ error) {
		mu.Lock()
		got = append(got, line{down, n})
		mu.Unlock()
	}}
	err := errors.New("refused")
	for i := 0; i < 5; i++ {
		s.members(0, 1, nil) // 5 subs live
	}
	s.members(1, -1, err) // 1 down: logged
	s.members(-1, 1, nil) // back up: held, then logged
	time.Sleep(80 * time.Millisecond)
	for i := 0; i < 5; i++ { // all 5 blip down and back inside the quiet period
		s.members(1, -1, err)
	}
	for i := 0; i < 5; i++ {
		s.members(-1, 1, nil)
	}
	time.Sleep(80 * time.Millisecond)
	s.members(1, -1, err) // later: ONE goes down
	time.Sleep(80 * time.Millisecond)
	s.stop()
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || got[2] != (line{true, 1}) {
		t.Fatalf("lines %v, want [{down 1} {up 0} {down 1}]", got)
	}
}
