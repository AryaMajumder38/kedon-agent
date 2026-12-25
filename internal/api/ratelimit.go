package api

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// Per-tenant rate limits on the LLM-cost endpoints, counted in Sider
// fixed one-minute windows. They are off when the limit is 0 or no Bus is
// configured, and fail open: any Sider trouble lets the request through
// (sider.Bus.Allow never refuses on error). Postgres-side budgets (tokens,
// autonomy limits) stay the real guard; this only caps request bursts.

const (
	rateGroupLLM   = "llm"
	rateGroupInbox = "inbox"
	rateWindow     = time.Minute
)

// limiter is the subset of *sider.Bus the rate limits need; tests fake it.
type limiter interface {
	Allow(ctx context.Context, key string, limit int, window time.Duration) (allowed bool, retryAfter time.Duration)
}

func rateKey(tenant, group string) string {
	return "sutr:rl:" + changes.TenantKey(tenant) + ":" + group
}

func (s *Server) rateLimitFor(group string) int {
	switch group {
	case rateGroupLLM:
		return s.RateLLMPerMin
	case rateGroupInbox:
		return s.RateInboxPerMin
	}
	return 0
}

// allowRate counts the request against the tenant's group quota. It writes a
// 429 and returns false when the quota is exhausted. Call it only after
// authentication (s.auth, or the inbox HMAC/Bearer check): with API auth
// enabled an unauthenticated caller cannot burn a tenant's quota. With API
// auth off every caller is anonymous, so the LLM limit counts them all (it
// caps LLM spend; anyone can call those routes then). /inbox calls it only
// for verified callers: with unsigned webhooks allowed, or auth off and no
// webhook secret, the inbox limit does not apply.
func (s *Server) allowRate(w http.ResponseWriter, r *http.Request, group string) bool {
	limit := s.rateLimitFor(group)
	if s.limiter == nil || limit <= 0 {
		return true
	}
	allowed, retryAfter := s.limiter.Allow(r.Context(), rateKey(r.PathValue("tenant"), group), limit, rateWindow)
	if allowed {
		return true
	}
	secs := int(math.Ceil(retryAfter.Seconds()))
	if secs < 1 {
		secs = 1
	}
	w.Header().Set("Retry-After", strconv.Itoa(secs))
	writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
	return false
}

// rateLimited wraps a handler that already runs behind s.auth.
func (s *Server) rateLimited(group string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.allowRate(w, r, group) {
			return
		}
		next(w, r)
	}
}
