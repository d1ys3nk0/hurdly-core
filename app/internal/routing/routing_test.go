package routing_test

import (
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"testing"
)

func TestInboundPolicyAndPool(t *testing.T) {
	c := &config.Config{Policies: []config.Policy{{Name: "shared", DefaultAction: "proxy", Rules: []config.Rule{{Domain: "example.test", Action: "direct"}, {CIDR: "192.0.2.0/24", Action: "block"}}}}, Listeners: []config.Listener{{Name: "a", Policy: "shared", Pool: "pool-a"}, {Name: "b", Policy: "shared", Pool: "pool-b"}}}
	r, err := routing.New(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ in, host, action, pool string }{
		{"a", "EXAMPLE.TEST", "direct", ""}, {"a", "example.test:443", "direct", ""}, {"a", "192.0.2.5", "block", ""}, {"a", "else.test", "proxy", "pool-a"}, {"b", "else.test", "proxy", "pool-b"}, {"unknown", "else.test", "block", ""},
	} {
		got := r.Decide(tc.in, tc.host)
		if got.Action != tc.action || got.Pool != tc.pool {
			t.Errorf("%s %s: %+v", tc.in, tc.host, got)
		}
	}
}

func TestDestinationPortDoesNotChangePolicy(t *testing.T) {
	c := &config.Config{Policies: []config.Policy{{Name: "p", Rules: []config.Rule{{Domain: "example.test", Action: "block"}, {IP: "2001:db8::1", Action: "direct"}}}}, Listeners: []config.Listener{{Name: "i", Policy: "p", Pool: "pool"}}}
	r, err := routing.New(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ host, action string }{{"example.test", "block"}, {"example.test:443", "block"}, {"2001:db8::1", "direct"}, {"[2001:db8::1]:443", "direct"}} {
		if got := r.Decide("i", tc.host); got.Action != tc.action {
			t.Errorf("%s: %+v", tc.host, got)
		}
	}
}

func TestProxyDecisionCarriesExplicitFallbackAcrossReload(t *testing.T) {
	disabled := false
	c := &config.Config{Policies: []config.Policy{{Name: "p", KillSwitch: &disabled, Fallback: "direct"}}, Listeners: []config.Listener{{Name: "in", Policy: "p", Pool: "pool"}}}
	r, err := routing.New(c)
	if err != nil {
		t.Fatal(err)
	}
	if d := r.Decide("in", "example.test"); !d.AllowDirectFallback {
		t.Fatal("explicit fallback missing from proxy decision")
	}
	c.Policies[0].Fallback = "block"
	r, err = routing.New(c)
	if err != nil {
		t.Fatal(err)
	}
	if d := r.Decide("in", "example.test"); d.AllowDirectFallback {
		t.Fatal("block fallback allowed direct routing")
	}
}
