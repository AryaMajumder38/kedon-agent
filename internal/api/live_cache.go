package api

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
)

// Read cache for /live-snapshot and /dashboard (Sider-backed path only).
//
// Per tenant, in process memory only (snapshots hold PII and never go into
// Sider). The cache path runs only while the tenant's change signal is live
// (subscription up and local bus healthy); otherwise both endpoints run
// their old handler unchanged. An entry is served only when its gen equals
// the signal's current gen and it is younger than cacheTTL, and it is stored
// only from a build that started while live. The gen is read BEFORE the
// Postgres reads that fill the entry, so a change whose gen bump lands
// during the build makes the (possibly stale) entry unservable.
//
// The API's own commits bump gen synchronously before the handler returns
// (Server.WrapChangeSink), so a read after the API's own write never gets a
// pre-write entry. A write by another process (the worker) is seen once its
// hint arrives, or at the latest after cacheTTL.
//
// Payloads are identical for every role today; if a read ever becomes
// role-dependent, the key MUST include the role.

const defaultCacheMaxTenants = 4096

type cacheEntry struct {
	gen  uint64
	at   time.Time
	snap LiveOrchestrationSnapshot
}

type readCache struct {
	mu      sync.Mutex
	max     int
	ttl     time.Duration // eviction age; serving uses liveConfig.cacheTTL
	entries map[string]cacheEntry
}

func newReadCache(max int) *readCache {
	return &readCache{max: max, ttl: defaultLiveConfig().cacheTTL, entries: map[string]cacheEntry{}}
}

func (c *readCache) get(tenant string) (cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[tenant]
	return e, ok
}

// store records snap for tenant under gen unless a newer entry exists.
func (c *readCache) store(tenant string, gen uint64, snap LiveOrchestrationSnapshot) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries[tenant]; ok && old.gen > gen {
		return
	}
	if _, ok := c.entries[tenant]; !ok {
		// New tenant: drop expired entries (they can never be served), then
		// the oldest one if still at the bound.
		for k, e := range c.entries {
			if now.Sub(e.at) >= c.ttl {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= c.max {
			var oldestK string
			var oldest time.Time
			for k, e := range c.entries {
				if oldestK == "" || e.at.Before(oldest) {
					oldestK, oldest = k, e.at
				}
			}
			delete(c.entries, oldestK)
		}
	}
	c.entries[tenant] = cacheEntry{gen: gen, at: now, snap: snap}
}

func (c *readCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// cachedLive returns the tenant's live snapshot from the cache when it is
// provably current, else builds it (shared per tenant+gen). live is false
// when the signal is not live: the caller then runs the old handler.
func (lv *liveState) cachedLive(ctx context.Context, tenant string) (snap LiveOrchestrationSnapshot, live bool, err error) {
	tenant = changes.TenantKey(tenant)
	// The request holds a signal ref; the hub linger keeps the tenant
	// subscribed between requests, so it can become live.
	sig, release := lv.hub.acquire(tenant)
	defer release()
	// live before gen: see buildLiveShared.
	if !sig.live() {
		return LiveOrchestrationSnapshot{}, false, nil
	}
	if e, hit := lv.cache.get(tenant); hit && e.gen == sig.gen() && time.Since(e.at) < lv.cfg.cacheTTL {
		return e.snap, true, nil
	}
	snap, _, err = lv.buildLiveShared(ctx, tenant)
	return snap, true, err
}

// serveCached runs the cache path for /live-snapshot and /dashboard. It
// reports false when the signal is not live or on a cache-path error other
// than an unknown tenant, so the caller runs the old code path. An unknown
// tenant gets the old path's 404 directly instead of querying again.
func (s *Server) serveCached(w http.ResponseWriter, r *http.Request, write func(LiveOrchestrationSnapshot)) bool {
	snap, live, err := s.live.cachedLive(r.Context(), r.PathValue("tenant"))
	if !live {
		return false
	}
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown tenant")
		return true
	}
	if err != nil {
		return false
	}
	write(snap)
	return true
}

// liveSnapshotCached serves /live-snapshot from the read cache.
func (s *Server) liveSnapshotCached(w http.ResponseWriter, r *http.Request) bool {
	return s.serveCached(w, r, func(snap LiveOrchestrationSnapshot) {
		snap.ServerTime = time.Now().UTC()
		writeJSON(w, 200, snap)
	})
}

// dashboardCached serves /dashboard (same JSON as Store.Dashboard) from the
// read cache.
func (s *Server) dashboardCached(w http.ResponseWriter, r *http.Request) bool {
	return s.serveCached(w, r, func(snap LiveOrchestrationSnapshot) {
		writeJSON(w, 200, snap.Dashboard)
	})
}

// oldPathFailed tells the hub that the old handler's read failed (unknown
// tenant, cancelled request, error), so a signal that never built is dropped
// without linger. Nil-safe (Sider off: no-op).
func (lv *liveState) oldPathFailed(tenant string) {
	if lv != nil {
		lv.hub.readFailed(tenant)
	}
}
