package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/config"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

// recordHandler collects log records for assertions.
type recordHandler struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.recs = append(h.recs, r)
	h.mu.Unlock()
	return nil
}
func (h *recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordHandler) atLeast(level slog.Level) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, r := range h.recs {
		if r.Level >= level {
			out = append(out, r.Message)
		}
	}
	return out
}

// closedLoopbackAddr returns a loopback address with nothing listening.
func closedLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// A stream that only ends when the server's shutdown hook runs (as the live
// feeds end only on apiServer.Close) must not hold Shutdown until its
// deadline.
func TestHTTPServerShutdownHookEndsStreams(t *testing.T) {
	done := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(done) }) }
	t.Cleanup(stop)

	started := make(chan struct{})
	var startOnce sync.Once
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		startOnce.Do(func() { close(started) })
		select {
		case <-r.Context().Done():
		case <-done:
		}
	})

	srv := newHTTPServer("127.0.0.1:0", h, stop)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	t0 := time.Now()
	err = srv.Shutdown(ctx)
	if took := time.Since(t0); err != nil || took > time.Second {
		t.Fatalf("Shutdown with an open stream: err=%v after %v; want nil quickly", err, took)
	}
}

func TestStoreSinkNeverTypedNil(t *testing.T) {
	called := false
	wrap := func(next changes.Sink) changes.Sink {
		called = true
		return next
	}
	if s := storeSink(nil, wrap); s != nil {
		t.Fatalf("storeSink(nil bus) = %#v; want a nil interface", s)
	}
	if called {
		t.Fatal("wrap must not be called without a bus")
	}

	bus, err := sider.New(sider.Options{Addr: closedLoopbackAddr(t), Logger: slog.New(&recordHandler{})})
	if err != nil || bus == nil {
		t.Fatalf("sider.New: %v", err)
	}
	defer bus.Close()

	if s := storeSink(bus, nil); s != changes.Sink(bus) {
		t.Fatalf("storeSink(bus, nil) = %#v; want the bus", s)
	}
	if s := storeSink(bus, func(changes.Sink) changes.Sink { return nil }); s != changes.Sink(bus) {
		t.Fatalf("nil wrap result = %#v; want the bus", s)
	}
	var got []changes.Change
	custom := changes.SinkFunc(func(_ context.Context, c changes.Change) { got = append(got, c) })
	s := storeSink(bus, func(next changes.Sink) changes.Sink {
		if next != changes.Sink(bus) {
			t.Errorf("wrap got %#v; want the bus", next)
		}
		return custom
	})
	s.Changed(context.Background(), changes.Change{Tenant: "t"})
	if len(got) != 1 {
		t.Fatalf("wrapped sink not used: %v", got)
	}
}

// Sider down at startup: the bus reports the state once; openSider must not
// add a second warning for the same transition.
func TestOpenSiderUnreachableLogsOneWarning(t *testing.T) {
	h := &recordHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })

	bus := openSider(config.Config{SiderAddr: closedLoopbackAddr(t), SiderTimeoutMS: 250}, "api")
	if bus == nil {
		t.Fatal("openSider returned nil for a loopback address")
	}
	defer bus.Close()

	deadline := time.Now().Add(3 * time.Second)
	for len(h.atLeast(slog.LevelWarn)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // let the ping goroutine finish
	warns := h.atLeast(slog.LevelWarn)
	if len(warns) != 1 {
		t.Fatalf("warnings = %q; want exactly one", warns)
	}
	if !strings.Contains(warns[0], "sider unreachable") {
		t.Fatalf("warning = %q; want the bus's own state line", warns[0])
	}
	infos := 0
	for _, m := range h.atLeast(slog.LevelInfo) {
		if strings.Contains(m, "enabled") {
			infos++
		}
	}
	if infos != 1 {
		t.Fatalf("want one 'enabled' info line, got %d", infos)
	}
}
