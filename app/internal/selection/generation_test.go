package selection

import (
	"testing"
	"time"
)

func TestInheritSelectionState(t *testing.T) {
	old := &Selector{mode: "manual", current: "removed-member"}
	next := &Selector{mode: "manual"}
	if err := next.InheritState(old); err != nil {
		t.Fatal(err)
	}
	if next.ManualPin() != "removed-member" {
		t.Fatal("missing pin was not retained")
	}
	expiry := time.Now().Add(time.Minute)
	a := &Selector{mode: "sticky"}
	a.ConfigureSticky("username", true, time.Minute, 10)
	a.sticky.entries["tcp|alice"] = assignment{id: "member-a", expires: expiry}
	b := &Selector{mode: "sticky"}
	b.ConfigureSticky("username", true, time.Minute, 10)
	if err := b.InheritState(a); err != nil {
		t.Fatal(err)
	}
	got := b.sticky.entries["tcp|alice"]
	if got.id != "member-a" || !got.expires.Equal(expiry) {
		t.Fatalf("assignment changed: %+v", got)
	}
	a.sticky.entries["tcp|alice"] = assignment{id: "changed"}
	if b.sticky.entries["tcp|alice"].id != "member-a" {
		t.Fatal("assignment map is shared")
	}
	incompatible := &Selector{mode: "sticky"}
	incompatible.ConfigureSticky("destination", true, time.Minute, 10)
	if err := incompatible.InheritState(a); err == nil {
		t.Fatal("incompatible affinity accepted")
	}
}
