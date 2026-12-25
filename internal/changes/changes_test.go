package changes

import (
	"fmt"
	"reflect"
	"testing"
)

func TestChannelIncludesCanonicalTenant(t *testing.T) {
	if got := Channel(" 11111111-AAAA-1111-1111-111111111111 "); got != "sutr:changed:11111111-aaaa-1111-1111-111111111111" {
		t.Fatalf("Channel = %q", got)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	cases := []Change{
		{Tenant: "t1"},
		{Tenant: "t1", Sessions: []string{"agent:t1:a", "agent:t1:b"}},
		{Tenant: "t1", AllSessions: true},
	}
	for _, c := range cases {
		got, err := Decode("T1", Encode(c))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("round trip %+v -> %+v", c, got)
		}
	}
}

func TestEncodeCarriesIDsOnly(t *testing.T) {
	if got := string(Encode(Change{Tenant: "secret-tenant", Sessions: []string{"agent:x"}})); got != `{"s":["agent:x"]}` {
		t.Fatalf("payload = %s", got)
	}
	if got := string(Encode(Change{Tenant: "t"})); got != `{}` {
		t.Fatalf("payload = %s", got)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	if _, err := Decode("t", []byte("{nope")); err != ErrPayload {
		t.Fatalf("err = %v", err)
	}
	if c, err := Decode("t", nil); err != nil || c.Tenant != "t" {
		t.Fatalf("empty payload: %+v %v", c, err)
	}
}

func TestMergeDedupsAndWidens(t *testing.T) {
	m := Merge(Change{Tenant: "t", Sessions: []string{"a", "b"}}, Change{Tenant: "t", Sessions: []string{"b", "c", ""}})
	if !reflect.DeepEqual(m.Sessions, []string{"a", "b", "c"}) || m.AllSessions {
		t.Fatalf("merge = %+v", m)
	}
	var many Change
	for i := 0; i <= MaxSessions; i++ {
		many = Merge(many, Change{Tenant: "t", Sessions: []string{fmt.Sprint(i)}})
	}
	if !many.AllSessions || many.Sessions != nil {
		t.Fatalf("expected widening past %d sessions: %+v", MaxSessions, many)
	}
	if !Merge(Change{Tenant: "t", AllSessions: true}, Change{Tenant: "t", Sessions: []string{"x"}}).Touches("anything") {
		t.Fatal("AllSessions must touch every session")
	}
}

func TestTouches(t *testing.T) {
	c := Change{Tenant: "t", Sessions: []string{"agent:t:1"}}
	if !c.Touches("agent:t:1") || c.Touches("agent:t:2") {
		t.Fatal("Touches wrong")
	}
}
