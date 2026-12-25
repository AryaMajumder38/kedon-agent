// Package changes describes "these committed rows changed" hints that sutr-os
// publishes after a Postgres transaction commits, so live views can refresh
// without polling. A change carries ids only, never row data: names, phone
// numbers and message bodies never leave Postgres through this path.
//
// Changes are hints. Delivery is at most once, so a missed or duplicated change
// may only make a view refresh later or once more, never show wrong data:
// readers always reload from Postgres.
package changes

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// MaxSessions caps the session ids one Change carries; beyond it the change
// is widened to AllSessions so messages stay small.
const MaxSessions = 32

// Change says that rows of one tenant were committed.
type Change struct {
	// Tenant is the tenant id. Always set; see TenantKey for its canonical form.
	Tenant string
	// Sessions lists agent workflow ids whose session view changed.
	Sessions []string
	// AllSessions means any session view of the tenant may have changed
	// (daily usage, bulk cancellation, an escalation without a workflow id).
	AllSessions bool
}

// Sink receives changes after commit. Implementations must not block the
// caller for long and must never fail the caller's write.
type Sink interface {
	Changed(ctx context.Context, c Change)
}

// SinkFunc adapts a function to Sink.
type SinkFunc func(ctx context.Context, c Change)

// Changed calls f.
func (f SinkFunc) Changed(ctx context.Context, c Change) { f(ctx, c) }

// TenantKey is the canonical tenant form used in every key and channel:
// trimmed and lower case, matching the case-insensitive tenant check in auth.
func TenantKey(tenant string) string { return strings.ToLower(strings.TrimSpace(tenant)) }

// Channel is the per-tenant pub/sub channel. The tenant is part of the name,
// so a subscriber only ever receives its own tenant's hints.
func Channel(tenant string) string { return "sutr:changed:" + TenantKey(tenant) }

// Touches reports whether the change may affect the given session view.
func (c Change) Touches(session string) bool {
	if c.AllSessions {
		return true
	}
	for _, s := range c.Sessions {
		if s == session {
			return true
		}
	}
	return false
}

// Merge combines two changes of the same tenant.
func Merge(a, b Change) Change {
	out := Change{Tenant: a.Tenant, AllSessions: a.AllSessions || b.AllSessions}
	if out.Tenant == "" {
		out.Tenant = b.Tenant
	}
	if out.AllSessions {
		return out
	}
	seen := make(map[string]struct{}, len(a.Sessions)+len(b.Sessions))
	for _, s := range append(append([]string(nil), a.Sessions...), b.Sessions...) {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out.Sessions = append(out.Sessions, s)
	}
	if len(out.Sessions) > MaxSessions {
		out.Sessions, out.AllSessions = nil, true
	}
	return out
}

type wire struct {
	S []string `json:"s,omitempty"`
	A bool     `json:"a,omitempty"`
}

// Encode returns the message payload. The tenant is not repeated: it is in
// the channel name.
func Encode(c Change) []byte {
	c = Merge(c, Change{})
	b, _ := json.Marshal(wire{S: c.Sessions, A: c.AllSessions})
	return b
}

// ErrPayload reports a payload that is not a change message.
var ErrPayload = errors.New("changes: malformed payload")

// Decode parses a payload received on Channel(tenant).
func Decode(tenant string, payload []byte) (Change, error) {
	var w wire
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &w); err != nil {
			return Change{}, ErrPayload
		}
	}
	return Merge(Change{Tenant: TenantKey(tenant), Sessions: w.S, AllSessions: w.A}, Change{}), nil
}
