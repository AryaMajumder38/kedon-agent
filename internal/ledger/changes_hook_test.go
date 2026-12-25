package ledger

import (
	"context"
	"reflect"
	"testing"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

func TestChangedIsNilSafeAndCanonicalisesTenant(t *testing.T) {
	ctx := context.Background()
	var nilStore *Store
	nilStore.changed(ctx, changes.Change{Tenant: "t"}) // must not panic
	(&Store{}).changed(ctx, changes.Change{Tenant: "t"})

	var got []changes.Change
	s := &Store{Changes: changes.SinkFunc(func(_ context.Context, c changes.Change) { got = append(got, c) })}
	s.changed(ctx, changes.Change{})
	s.changed(ctx, changes.Change{Tenant: "   "})
	if len(got) != 0 {
		t.Fatalf("empty tenant must publish nothing, got %+v", got)
	}
	s.changed(ctx, changes.Change{Tenant: " AbC-1 ", Sessions: []string{"agent:x"}})
	want := []changes.Change{{Tenant: "abc-1", Sessions: []string{"agent:x"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestChangedContainsPanickingSink(t *testing.T) {
	calls := 0
	s := &Store{Changes: changes.SinkFunc(func(context.Context, changes.Change) {
		calls++
		panic("sink bug")
	})}
	for range 3 { // logs once, never propagates
		s.changed(context.Background(), changes.Change{Tenant: "t"})
	}
	if calls != 3 {
		t.Fatalf("sink called %d times, want 3", calls)
	}
}

func TestSessionChangeDropsEmptyAndDuplicateIDs(t *testing.T) {
	if got := sessionChange("t", "", ""); got.Sessions != nil || got.AllSessions {
		t.Fatalf("no ids: got %+v", got)
	}
	got := sessionChange("t", "agent:a", "", "agent:b", "agent:a")
	want := changes.Change{Tenant: "t", Sessions: []string{"agent:a", "agent:b"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
