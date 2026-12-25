package sider

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

// breaker skips commands for a while after an error so an outage costs each
// caller nothing instead of a full timeout (and a pool slot held by a dial).
// Backoff starts at breakerMin and doubles per failed probe up to breakerMax;
// any success closes it. Once the backoff has passed, exactly one caller (the
// probe) is let through; the others keep skipping until it reports.
type breaker struct {
	mu        sync.Mutex
	backoff   time.Duration // 0 = closed
	openUntil time.Time
	probing   bool
}

// open reports whether commands are currently skipped, without claiming the
// probe.
func (k *breaker) open() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.backoff > 0 && (k.probing || time.Now().Before(k.openUntil))
}

// begin reports whether a command may run now, and whether it is the probe.
func (k *breaker) begin() (ok, probe bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.backoff == 0 {
		return true, false
	}
	if k.probing || time.Now().Before(k.openUntil) {
		return false, false
	}
	k.probing = true
	return true, true
}

// tripped reports whether a failure has not yet been followed by a success,
// whether or not the backoff has passed.
func (k *breaker) tripped() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.backoff > 0
}

func (k *breaker) success() {
	k.mu.Lock()
	k.backoff, k.probing = 0, false
	k.mu.Unlock()
}

// failure opens the breaker. Only a failed probe (or the first failure)
// escalates the backoff, so a burst of in-flight failures does not jump
// straight to breakerMax.
func (k *breaker) failure(probe bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch {
	case k.backoff == 0:
		k.backoff = breakerMin
	case probe:
		k.backoff = min(2*k.backoff, breakerMax)
	default:
		return // already open; an older in-flight command failing adds nothing
	}
	k.openUntil = time.Now().Add(k.backoff)
	k.probing = false
}

// abandon releases a claimed probe without a verdict.
func (k *breaker) abandon(probe bool) {
	if !probe {
		return
	}
	k.mu.Lock()
	k.probing = false
	k.mu.Unlock()
}

// stateLog logs transitions of a two-state health signal (down/up), at most
// once per `every`. A transition that falls inside the quiet period is not
// lost: the latest state is logged when the period ends, if it still differs
// from the last state logged. It never logs per request.
type stateLog struct {
	mu      sync.Mutex
	every   time.Duration
	emit    func(down bool, n int, err error)
	count   int   // members: number of members down (state = count > 0)
	live    int   // members: number of members live
	peak    int   // members: most members down since the last line (reported count)
	down    bool  // current state
	err     error // latest error while down
	logged  bool  // last state logged (initially up)
	lastAt  time.Time
	timer   *time.Timer
	stopped bool
}

// set records the current state.
func (s *stateLog) set(down bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !down && !s.down && !s.logged {
		return // fast path: healthy and nothing pending
	}
	s.down = down
	if down {
		s.err = err
	}
	s.flushLocked()
}

// members updates the counts of members (subscriptions) that are down and
// that are live, then derives the state: down while any member is down, up
// only once no member is down AND at least one is live. With no member left
// at all (every subscription closed, e.g. during an outage) nothing changes:
// a "down" line already logged stays standing until a member is live again,
// so closing a subscription is never reported as a recovery and a recovery
// is never lost.
func (s *stateLog) members(dDown, dLive int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count = max(0, s.count+dDown)
	s.live = max(0, s.live+dLive)
	s.peak = max(s.peak, s.count)
	if dDown > 0 && err != nil {
		s.err = err
	}
	switch {
	case s.count > 0:
		s.down = true
	case s.live > 0:
		s.down, s.err = false, nil
	default:
		return
	}
	s.flushLocked()
}

func (s *stateLog) flushLocked() {
	if s.stopped {
		return
	}
	if s.down == s.logged {
		if !s.down {
			s.peak = s.count // a held outage collapsed unlogged: forget its peak
		}
		return
	}
	wait := s.every - time.Since(s.lastAt)
	if s.lastAt.IsZero() || wait <= 0 {
		s.logged, s.lastAt = s.down, time.Now()
		n := s.count
		if s.down {
			// A held "down" line reports how many went down, even if some
			// closed before it was flushed (count alone could read 0).
			n = max(n, s.peak)
		}
		s.peak = s.count
		s.emit(s.down, n, s.err)
		return
	}
	if s.timer == nil {
		s.timer = time.AfterFunc(wait, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.timer = nil
			s.flushLocked()
		})
	}
}

func (s *stateLog) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func (b *Bus) logCmdState(down bool, _ int, err error) {
	if down {
		b.log.Warn("sider unreachable; continuing without it (Postgres only, rate limits open)",
			"class", errClass(err), "err", redactText(err, b.token))
		return
	}
	b.log.Info("sider reachable again")
}

func (b *Bus) logSubState(down bool, n int, err error) {
	if down {
		b.log.Warn("sider subscriptions down; live views poll Postgres",
			"subscriptions_down", n, "class", errClass(err), "err", redactText(err, b.token))
		return
	}
	b.log.Info("sider subscriptions live again")
}

// errClass names the kind of failure for logs.
func errClass(err error) string {
	var srv client.ServerError
	var ne net.Error
	switch {
	case err == nil:
		return "unknown"
	case strings.Contains(err.Error(), "authentication failed"),
		errors.As(err, &srv) && strings.HasPrefix(string(srv), "NOAUTH"):
		// "authentication failed" is the client's wrap of a refused token;
		// NOAUTH is the server's reply when no token was sent at all.
		return "auth"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, client.ErrClosed):
		return "closed"
	case errors.Is(err, client.ErrProtocol):
		return "protocol"
	case errors.As(err, &srv):
		return "server"
	}
	return "network"
}

// redactText returns err's text with the token removed. The Sider client
// never puts the token in an error, but this keeps it that way.
func redactText(err error, token string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	return msg
}

// redactErr returns err unchanged unless its text contains the token.
func redactErr(err error, token string) error {
	if err == nil || token == "" || !strings.Contains(err.Error(), token) {
		return err
	}
	return redacted{msg: redactText(err, token), err: err}
}

type redacted struct {
	msg string
	err error
}

func (r redacted) Error() string { return r.msg }

// Is keeps errors.Is working for sentinel checks without exposing the text.
func (r redacted) Is(target error) bool { return errors.Is(r.err, target) }
