package routing_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

func TestOverridePersistenceAndRollback(t *testing.T) {
	c := &config.Config{Policies: []config.Policy{{Name: "p", Rules: []config.Rule{{Name: "exception", Domain: "direct.test", Action: "direct"}}}}, Listeners: []config.Listener{{Name: "a", Policy: "p", Pool: "one"}, {Name: "b", Policy: "p", Pool: "two"}}}
	path := filepath.Join(t.TempDir(), "rules.json")
	d, err := routing.NewDispatcher(c, path)
	if err != nil {
		t.Fatal(err)
	}
	rules := []config.Rule{{Name: "exact", Domain: "x.example.test", Action: "block"}, {Name: "suffix", DomainSuffix: "example.test", Action: "direct"}, {Name: "ip", IP: "192.0.2.1", Action: "direct"}, {Name: "net", CIDR: "192.0.2.0/24", Action: "block"}}
	if err := d.Update("p", rules); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ in, host, action, pool, rule string }{{"a", "x.example.test", "block", "", "exact"}, {"a", "y.example.test", "direct", "", "suffix"}, {"a", "192.0.2.1", "direct", "", "ip"}, {"a", "192.0.2.2", "block", "", "net"}, {"b", "other.test", "proxy", "two", ""}, {"a", "direct.test", "direct", "", "exception"}} {
		got := d.Decide(tc.in, tc.host)
		if got.Inbound != tc.in || got.Action != tc.action || got.Pool != tc.pool || got.Rule != tc.rule {
			t.Errorf("%s: %+v", tc.host, got)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Update("p", rules); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("repeat update changed state")
	}
	if err := d.Update("p", []config.Rule{{CIDR: "broken", Action: "proxy"}}); err == nil {
		t.Fatal("invalid update accepted")
	}
	after, _ = os.ReadFile(path)
	if string(before) != string(after) || d.Decide("a", "x.example.test").Action != "block" {
		t.Fatal("invalid update changed working state")
	}
	restored, err := routing.NewDispatcher(c, path)
	if err != nil {
		t.Fatal(err)
	}
	if got := restored.Decide("a", "direct.test"); got.Action != "direct" || got.Rule != "exception" {
		t.Fatalf("reload lost exception: %+v", got)
	}
}

func TestWriteFailureLeavesActiveSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	c := &config.Config{Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "a", Policy: "p", Pool: "one"}}}
	d, err := routing.NewDispatcher(c, filepath.Join(dir, "rules.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Update("p", []config.Rule{{Domain: "example.test", Action: "direct"}}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "rules.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := d.Update("p", []config.Rule{{Domain: "example.test", Action: "block"}}); err == nil {
		t.Fatal("write failure accepted")
	}
	if got := d.Decide("a", "example.test"); got.Action != "direct" {
		t.Fatalf("failed update activated: %+v", got)
	}
}

func TestConcurrentDecisionsAndUpdates(t *testing.T) {
	c := &config.Config{Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "a", Policy: "p", Pool: "one"}}}
	d, err := routing.NewDispatcher(c, filepath.Join(t.TempDir(), "rules.json"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			d.Decide("a", "example.test")
		}
	}()
	for i := 0; i < 10; i++ {
		if err := d.Update("p", []config.Rule{{Domain: "example.test", Action: "direct"}}); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}
