// Package sidertest starts a real Sider server for integration tests.
//
// It uses $SIDER_BIN (a missing path fails the test, so a typo is not mistaken
// for "no binary"), else "sider" on $PATH, and skips when neither exists. The
// binary must report version 2.2.x; another version fails (SIDER_BIN) or
// skips (PATH). Build one with:
//
//	cd "$(go env GOMODCACHE)/github.com/!agnibha!ray/sider/v2@v2.2.0" && \
//	  CGO_ENABLED=0 go build -o /some/dir/sider .
package sidertest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

// Server is a running (or stopped) Sider process on a fixed loopback port.
type Server struct {
	Addr  string // 127.0.0.1:PORT, stable across Restart
	Token string // random per server; never logged

	t       testing.TB
	bin     string
	dir     string
	tokFile string
	mu      sync.Mutex
	cmd     *exec.Cmd
	exited  chan struct{} // closed when cmd has exited and been waited for
}

// Bin returns the Sider binary path ("" when none is available) and whether
// it came from $SIDER_BIN.
func Bin() (path string, explicit bool) {
	if p := os.Getenv("SIDER_BIN"); p != "" {
		return p, true
	}
	if p, err := exec.LookPath("sider"); err == nil {
		return p, false
	}
	return "", false
}

// wantVersion is the Sider release these tests are written against.
const wantVersion = "sider 2.2."

// Start launches Sider on a free loopback port with a random token and a
// temporary data directory. It skips the test when no binary is available and
// stops the server at cleanup.
func Start(t testing.TB) *Server {
	t.Helper()
	bin, explicit := Bin()
	if bin == "" {
		t.Skip("sider binary not found: set SIDER_BIN to a Sider 2.2.0 server binary")
	}
	if _, err := os.Stat(bin); err != nil {
		t.Fatalf("sidertest: SIDER_BIN=%s: %v", bin, err)
	}
	out, err := exec.Command(bin, "--version").Output()
	if v := strings.TrimSpace(string(out)); err != nil || !strings.HasPrefix(v, wantVersion) {
		msg := fmt.Sprintf("sidertest: %s reports %q (err %v), want %sx", bin, v, err, wantVersion)
		if explicit {
			t.Fatal(msg)
		}
		t.Skip(msg)
	}
	raw := make([]byte, 24)
	_, _ = rand.Read(raw)
	dir := t.TempDir()
	s := &Server{Token: hex.EncodeToString(raw), t: t, bin: bin, dir: dir,
		tokFile: filepath.Join(dir, "token")}
	if err := os.WriteFile(s.tokFile, []byte(s.Token), 0o600); err != nil {
		t.Fatalf("sidertest: token file: %v", err)
	}
	t.Cleanup(s.Stop)
	// The port is free when picked but not reserved, so another test process
	// can take it before Sider binds it. Try again on a new one.
	for range 5 {
		if s.Addr, err = freeAddr(); err != nil {
			t.Fatalf("sidertest: free port: %v", err)
		}
		if err = s.launch(10 * time.Second); err == nil {
			return s
		}
	}
	t.Fatalf("sidertest: %v", err)
	return nil
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// Stop kills the server (SIGKILL: no graceful shutdown) and waits for it.
// It is idempotent.
func (s *Server) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopLocked()
}

func (s *Server) stopLocked() {
	if s.cmd == nil {
		return
	}
	_ = s.cmd.Process.Kill()
	<-s.exited
	s.cmd = nil
}

// Restart starts the server again on the same address and data directory
// (stopping it first if running) and waits until it accepts commands.
func (s *Server) Restart() {
	s.t.Helper()
	if err := s.launch(10 * time.Second); err != nil {
		s.t.Fatalf("sidertest: %v", err)
	}
}

// launch starts Sider on s.Addr and waits until this very process answers a
// PING with this server's token: something else listening on the port is not
// enough. On error nothing is left running.
func (s *Server) launch(wait time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopLocked()
	cmd := exec.Command(s.bin,
		"--port", s.Addr, "--http-port", "",
		"--data-dir", filepath.Join(s.dir, "tables"), "--wal-file", filepath.Join(s.dir, "sider.wal"),
		"--auth-token-file", s.tokFile, "--sync", "never")
	if testing.Verbose() {
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start sider: %w", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	s.cmd, s.exited = cmd, exited

	deadline := time.Now().Add(wait)
	for {
		err := s.ping()
		select {
		case <-exited:
			s.cmd = nil
			return fmt.Errorf("sider exited while starting on %s", s.Addr)
		default:
		}
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			s.stopLocked()
			return fmt.Errorf("sider not ready on %s: %w", s.Addr, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *Server) ping() error {
	c, err := client.New(client.Options{Addr: s.Addr, Token: s.Token, PoolSize: 1,
		DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.Ping(ctx)
}

// String never includes the token.
func (s *Server) String() string { return fmt.Sprintf("sider@%s", s.Addr) }
