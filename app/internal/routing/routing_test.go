package routing_test

import (
	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/routing"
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
