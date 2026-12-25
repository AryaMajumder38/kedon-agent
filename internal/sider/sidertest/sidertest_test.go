package sidertest

import (
	"net"
	"testing"
	"time"
)

func TestStartStopRestart(t *testing.T) {
	s := Start(t)
	if c, err := net.Dial("tcp", s.Addr); err != nil {
		t.Fatal(err)
	} else {
		_ = c.Close()
	}
	s.Stop()
	if c, err := net.Dial("tcp", s.Addr); err == nil {
		_ = c.Close()
		t.Fatal("still listening after Stop")
	}
	s.Restart()
	if c, err := net.Dial("tcp", s.Addr); err != nil {
		t.Fatal(err)
	} else {
		_ = c.Close()
	}
}

// Another process on the port must not count as "ready": the caller would
// talk to a server that has a different token.
func TestLaunchRejectsForeignListener(t *testing.T) {
	a, b := Start(t), Start(t)
	b.Stop()
	own := b.Addr
	b.Addr = a.Addr
	if err := b.launch(5 * time.Second); err == nil {
		t.Fatal("launch reported ready on a port another server owns")
	}
	b.Addr = own
	b.Restart()
	if err := a.ping(); err != nil {
		t.Fatalf("first server disturbed: %v", err)
	}
	if err := b.ping(); err != nil {
		t.Fatalf("second server not usable on its own port: %v", err)
	}
}
