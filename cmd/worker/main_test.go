package main

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/config"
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

// Sider down at startup: the bus reports the state once; openSider must not
// add a second warning for the same transition.
func TestOpenSiderUnreachableLogsOneWarning(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	h := &recordHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })

	bus := openSider(config.Config{SiderAddr: addr, SiderTimeoutMS: 250}, "worker")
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
