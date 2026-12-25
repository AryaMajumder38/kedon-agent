package api

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

type fakeLimiter struct {
	mu      sync.Mutex
	allowed bool
	retry   time.Duration
	keys    []string
	limits  []int
}

func (f *fakeLimiter) Allow(ctx context.Context, key string, limit int, window time.Duration) (bool, time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keys = append(f.keys, key)
	f.limits = append(f.limits, limit)
	if window != time.Minute {
		panic("window must be one minute")
	}
	return f.allowed, f.retry
}

func (f *fakeLimiter) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.keys)
}

var llmRoutes = []string{"/ask", "/manage", "/agents/run", "/agents/manager/goal"}

func post(t *testing.T, h http.Handler, path string, body string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRateLimit_RefusalIs429WithRetryAfter(t *testing.T) {
	srv := NewServer(Options{RateLLMPerMin: 5, RateInboxPerMin: 7})
	fl := &fakeLimiter{allowed: false, retry: 1200 * time.Millisecond}
	srv.limiter = fl
	h := srv.Routes()
	upper := strings.ToUpper(tenantA)
	for _, r := range llmRoutes {
		rec := post(t, h, "/v1/tenants/"+upper+r, `{}`, nil)
		if rec.Code != 429 || rec.Header().Get("Retry-After") != "2" || !strings.Contains(rec.Body.String(), "rate limit exceeded") {
			t.Fatalf("%s: %d retry=%q %s", r, rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
		}
	}
	// Auth off and no webhook secret: inbox callers are unverified, so the
	// inbox limit does not apply (TestRateLimit_InboxSkippedForUnverifiedCallers
	// covers the verified inbox key and limit).
	rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", `{}`, nil)
	if rec.Code != 400 {
		t.Fatalf("inbox: %d %s", rec.Code, rec.Body.String())
	}
	want := []string{"sutr:rl:" + tenantA + ":llm", "sutr:rl:" + tenantA + ":llm", "sutr:rl:" + tenantA + ":llm",
		"sutr:rl:" + tenantA + ":llm"}
	if len(fl.keys) != len(want) {
		t.Fatalf("keys %v", fl.keys)
	}
	for i, k := range want {
		if fl.keys[i] != k {
			t.Fatalf("key %d = %q, want %q", i, fl.keys[i], k)
		}
	}
	if fl.limits[0] != 5 {
		t.Fatalf("limits %v", fl.limits)
	}
	// Sub-second retry rounds up to 1.
	fl.retry = 10 * time.Millisecond
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, nil); rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("retry-after %q", rec.Header().Get("Retry-After"))
	}
}

func TestRateLimit_AllowedReachesHandler(t *testing.T) {
	srv := NewServer(Options{RateLLMPerMin: 5, RateInboxPerMin: 5})
	fl := &fakeLimiter{allowed: true}
	srv.limiter = fl
	h := srv.Routes()
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, nil); rec.Code != 400 || !strings.Contains(rec.Body.String(), "prompt is required") {
		t.Fatalf("ask: %d %s", rec.Code, rec.Body.String())
	}
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", `{}`, nil); rec.Code != 400 || !strings.Contains(rec.Body.String(), "text is required") {
		t.Fatalf("inbox: %d %s", rec.Code, rec.Body.String())
	}
	if fl.calls() != 1 { // /ask only: the unverified inbox caller is not counted
		t.Fatalf("limiter calls %d", fl.calls())
	}
}

func TestRateLimit_OffWhenZeroOrNoBus(t *testing.T) {
	fl := &fakeLimiter{allowed: false, retry: time.Second}
	srv := NewServer(Options{}) // limits 0
	srv.limiter = fl
	h := srv.Routes()
	for _, r := range append(llmRoutes, "/inbox") {
		if rec := post(t, h, "/v1/tenants/"+tenantA+r, `{}`, nil); rec.Code == 429 {
			t.Fatalf("%s limited with limit 0", r)
		}
	}
	if fl.calls() != 0 {
		t.Fatal("limiter called with limit 0")
	}
	// Limits set but no Bus: off.
	srv = NewServer(Options{RateLLMPerMin: 1, RateInboxPerMin: 1})
	if srv.limiter != nil {
		t.Fatal("limiter without Bus")
	}
	h = srv.Routes()
	for i := 0; i < 3; i++ {
		if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, nil); rec.Code == 429 {
			t.Fatal("limited without Bus")
		}
	}
}

func TestRateLimit_AfterAuthAndWebhookVerification(t *testing.T) {
	fl := &fakeLimiter{allowed: false, retry: time.Second}
	srv := NewServer(Options{RateLLMPerMin: 1, RateInboxPerMin: 1,
		AuthTokens: map[string]AuthPrincipal{"tok-a": {TenantID: tenantA, Role: "owner"}}})
	srv.limiter = fl
	h := srv.Routes()
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, nil); rec.Code != 401 {
		t.Fatalf("no token: %d", rec.Code)
	}
	if rec := post(t, h, "/v1/tenants/"+tenantB+"/ask", `{}`, map[string]string{"Authorization": "Bearer tok-a"}); rec.Code != 403 {
		t.Fatalf("cross tenant: %d", rec.Code)
	}
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", `{"text":"x"}`, nil); rec.Code != 401 {
		t.Fatalf("inbox no token: %d", rec.Code)
	}
	if fl.calls() != 0 {
		t.Fatal("unauthenticated callers burned the tenant quota")
	}
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, map[string]string{"Authorization": "Bearer tok-a"}); rec.Code != 429 {
		t.Fatalf("authed: %d", rec.Code)
	}
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", `{"text":"x"}`, map[string]string{"Authorization": "Bearer tok-a"}); rec.Code != 429 {
		t.Fatalf("inbox authed: %d", rec.Code)
	}

	// HMAC webhook: bad signature is rejected before counting.
	secret := "s3cret"
	srv = NewServer(Options{RateInboxPerMin: 1, WebhookSecret: secret})
	fl = &fakeLimiter{allowed: false, retry: time.Second}
	srv.limiter = fl
	h = srv.Routes()
	body := []byte(`{"text":"hello"}`)
	if rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", string(body), map[string]string{"X-Hub-Signature-256": "sha256=00"}); rec.Code != 401 {
		t.Fatalf("bad sig: %d", rec.Code)
	}
	if fl.calls() != 0 {
		t.Fatal("bad signature counted")
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/"+tenantA+"/inbox", bytes.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", sig)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 429 || fl.calls() != 1 {
		t.Fatalf("good sig: %d calls=%d", rec.Code, fl.calls())
	}
}

// With a real (unreachable) Bus the limiter fails open: requests go through.
func TestRateLimit_LimiterErrorFailsOpen(t *testing.T) {
	bus, err := sider.New(sider.Options{Addr: "127.0.0.1:1", Timeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()
	srv := NewServer(Options{Bus: bus, RateLLMPerMin: 1, RateInboxPerMin: 1})
	defer srv.Close()
	h := srv.Routes()
	for i := 0; i < 4; i++ {
		start := time.Now()
		if rec := post(t, h, "/v1/tenants/"+tenantA+"/ask", `{}`, nil); rec.Code != 400 {
			t.Fatalf("call %d: %d %s (want fail-open to the handler's 400)", i, rec.Code, rec.Body.String())
		}
		if el := time.Since(start); el > 2*time.Second {
			t.Fatalf("fail-open too slow: %v", el)
		}
	}
}

// The /inbox limit counts only verified callers (HMAC or Bearer). With
// unsigned webhooks allowed, or auth off and no secret, nobody is verified,
// so the limit is skipped and anonymous floods cannot burn the quota.
func TestRateLimit_InboxSkippedForUnverifiedCallers(t *testing.T) {
	tokens := map[string]AuthPrincipal{"tok-a": {TenantID: tenantA, Role: "owner"}}
	for name, opts := range map[string]Options{
		"unsigned-allowed": {RateInboxPerMin: 1, AllowUnsignedWebhooks: true, AuthTokens: tokens},
		"auth-off":         {RateInboxPerMin: 1},
	} {
		srv := NewServer(opts)
		fl := &fakeLimiter{allowed: false, retry: time.Second}
		srv.limiter = fl
		h := srv.Routes()
		for i := 0; i < 3; i++ {
			// `{}` stops at the "text is required" check after the limit.
			if rec := post(t, h, "/v1/tenants/"+tenantA+"/inbox", `{}`, nil); rec.Code != 400 {
				t.Fatalf("%s: %d %s", name, rec.Code, rec.Body.String())
			}
		}
		if fl.calls() != 0 {
			t.Fatalf("%s: limiter called %d times for unverified callers", name, fl.calls())
		}
	}
	// A verified (HMAC) caller is still limited under the inbox key.
	secret := "s3cret"
	srv := NewServer(Options{RateInboxPerMin: 7, WebhookSecret: secret, AllowUnsignedWebhooks: true})
	fl := &fakeLimiter{allowed: false, retry: time.Second}
	srv.limiter = fl
	body := `{"text":"hello"}`
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	rec := post(t, srv.Routes(), "/v1/tenants/"+strings.ToUpper(tenantA)+"/inbox", body,
		map[string]string{"X-Hub-Signature-256": "sha256=" + hex.EncodeToString(mac.Sum(nil))})
	if rec.Code != 429 || fl.calls() != 1 || fl.keys[0] != "sutr:rl:"+tenantA+":inbox" || fl.limits[0] != 7 {
		t.Fatalf("verified: %d calls=%d keys=%v limits=%v", rec.Code, fl.calls(), fl.keys, fl.limits)
	}
}
