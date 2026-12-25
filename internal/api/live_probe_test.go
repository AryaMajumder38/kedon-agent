package api

import (
	"context"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/sider/sidertest"
)

// An idle API process (no writes, no rate-limited requests) must leave
// polling mode by itself once Sider is back: busSource.Healthy probes.
func TestBusSource_RecoversWithoutTraffic(t *testing.T) {
	srv := sidertest.Start(t)
	bus, err := sider.New(sider.Options{Addr: srv.Addr, Token: srv.Token, Timeout: 100 * time.Millisecond, Process: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()
	src := newBusSource(bus)

	srv.Stop()
	bus.Changed(context.Background(), changes.Change{Tenant: "11111111-1111-1111-1111-111111111111"})
	deadline := time.Now().Add(3 * time.Second)
	for src.Healthy() {
		if time.Now().After(deadline) {
			t.Fatal("bus still healthy with Sider stopped and a failed publish")
		}
		time.Sleep(50 * time.Millisecond)
	}

	srv.Restart()
	deadline = time.Now().Add(12 * time.Second) // health window (5 s) + probe pacing
	for !src.Healthy() {
		if time.Now().After(deadline) {
			t.Fatal("bus did not recover without traffic")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
