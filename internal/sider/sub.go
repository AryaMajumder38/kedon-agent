package sider

import (
	"context"
	"errors"
	"sync"

	"github.com/AgnibhaRay/sider/v2/client"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// EventKind classifies a subscription event.
type EventKind int

const (
	// EventChange carries a decoded change for the subscribed tenant.
	EventChange EventKind = iota + 1
	// EventResync means the subscription is (again) live: hints may have been
	// missed, so reload everything from Postgres.
	EventResync
	// EventDown means the subscription lost its connection: poll Postgres
	// until the next EventResync.
	EventDown
)

// Event is one subscription event.
type Event struct {
	Kind   EventKind
	Change changes.Change // set for EventChange
}

// TenantSub is a subscription to one tenant's change channel. It reconnects
// on its own; Events is closed after Close or when the Bus closes.
type TenantSub struct {
	b      *Bus
	tenant string // changes.TenantKey form
	sub    *client.Subscription
	ctx    context.Context
	cancel context.CancelFunc
	events chan Event
	done   chan struct{}
	once   sync.Once
}

// SubscribeTenant subscribes to changes.Channel(tenant). It returns at once
// and connects in the background; the first event is EventResync once live,
// or EventDown if the first attempt fails.
//
// The subscription also ends (and Events is closed) when ctx is done. On a
// nil Bus it returns ErrDisabled.
func (b *Bus) SubscribeTenant(ctx context.Context, tenant string) (*TenantSub, error) {
	if b == nil {
		return nil, ErrDisabled
	}
	key := changes.TenantKey(tenant)
	if key == "" {
		return nil, errors.New("sider: SubscribeTenant needs a tenant")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	b.subsMu.Lock()
	defer b.subsMu.Unlock()
	if b.subsClosed || b.closed.Load() {
		cancel()
		return nil, errBusClosed
	}
	sub, err := b.subCl.Subscribe(ctx, changes.Channel(key))
	if err != nil {
		cancel()
		return nil, redactErr(err, b.token)
	}
	s := &TenantSub{
		b: b, tenant: key, sub: sub, ctx: ctx, cancel: cancel,
		events: make(chan Event, eventsCap),
		done:   make(chan struct{}),
	}
	b.subs[s] = struct{}{}
	go s.run()
	return s, nil
}

func (s *TenantSub) run() {
	// state of this subscription as reported to b.subLog: 0 not yet known,
	// subDown or subLive.
	state := 0
	defer func() {
		switch state { // closed: no longer a member; never a recovery by itself
		case subDown:
			s.b.subLog.members(-1, 0, nil)
		case subLive:
			s.b.subLog.members(0, -1, nil)
		}
		s.b.subsMu.Lock()
		delete(s.b.subs, s)
		s.b.subsMu.Unlock()
		close(s.events)
		close(s.done)
	}()
	relay(s.ctx, s.tenant, s.sub.Messages(), s.events, func(isDown bool, err error) {
		switch {
		case isDown && state != subDown:
			dLive := 0
			if state == subLive {
				dLive = -1
			}
			state = subDown
			s.b.subLog.members(1, dLive, redactErr(err, s.b.token))
		case !isDown && state != subLive:
			dDown := 0
			if state == subDown {
				dDown = -1
			}
			state = subLive
			s.b.subLog.members(dDown, 1, nil)
		}
	})
}

const (
	subDown = 1
	subLive = 2
)

// relay translates client messages into Events until in is closed or ctx is
// done. It always keeps reading in, so a slow consumer can never stall the
// client's read loop: when out is full it holds at most one pending state
// event (Resync or Down, the latest wins and supersedes older pending
// changes) and one pending change (all later changes merged into it).
// onState is called when a Down or Resync arrives, not when it is delivered.
func relay(ctx context.Context, tenant string, in <-chan client.Message, out chan<- Event, onState func(down bool, err error)) {
	var state *Event
	var change *changes.Change
	for {
		var send chan<- Event
		var next Event
		switch {
		case state != nil:
			send, next = out, *state
		case change != nil:
			send, next = out, Event{Kind: EventChange, Change: *change}
		}
		select {
		case m, ok := <-in:
			if !ok {
				return
			}
			switch m.Kind {
			case client.KindMessage:
				c, err := changes.Decode(tenant, m.Payload)
				if err != nil {
					// Unknown payload: still a hint that something changed.
					c = changes.Change{Tenant: tenant, AllSessions: true}
				}
				if change != nil {
					c = changes.Merge(*change, c)
				}
				change = &c
			case client.KindResync:
				onState(false, nil)
				// A full reload covers every change pending before it.
				state, change = &Event{Kind: EventResync}, nil
			case client.KindDown:
				onState(true, m.Err)
				// The consumer polls until the next Resync, which covers these.
				state, change = &Event{Kind: EventDown}, nil
			}
		case send <- next:
			if state != nil {
				state = nil
			} else {
				change = nil
			}
		case <-ctx.Done():
			return
		}
	}
}

// Events returns the event stream.
func (s *TenantSub) Events() <-chan Event {
	if s == nil {
		return nil
	}
	return s.events
}

// Close ends the subscription. It is idempotent.
func (s *TenantSub) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.cancel()
		_ = s.sub.Close()
		<-s.done
	})
}
