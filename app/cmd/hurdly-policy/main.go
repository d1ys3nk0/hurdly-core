// hurdly-policy exports a sanitized portable configuration snapshot.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"strings"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
)

type rule struct {
	Domain       string `json:"domain,omitempty"`
	DomainSuffix string `json:"domain_suffix,omitempty"`
	IP           string `json:"ip,omitempty"`
	CIDR         string `json:"cidr,omitempty"`
	Action       string `json:"action"`
}
type policy struct {
	Name          string `json:"name"`
	DefaultAction string `json:"default_action"`
	Fallback      string `json:"fallback"`
	Rules         []rule `json:"rules"`
}
type pool struct {
	Name             string `json:"name"`
	Strategy         string `json:"strategy"`
	Affinity         string `json:"affinity"`
	StickyStrict     bool   `json:"sticky_strict"`
	StickyTTLSeconds int    `json:"sticky_ttl_seconds"`
	StickyMaxEntries int    `json:"sticky_max_entries"`
}
type listener struct {
	Name              string   `json:"name"`
	Type              string   `json:"type"`
	Pool              string   `json:"pool"`
	Policy            string   `json:"policy"`
	UDP               bool     `json:"udp"`
	AllowedSources    []string `json:"allowed_sources"`
	TUNAddress        []string `json:"tun_address"`
	TUNRoutes         []string `json:"tun_routes"`
	EffectiveFallback string   `json:"effective_fallback"`
}
type snapshot struct {
	Policies  []policy   `json:"policies"`
	Pools     []pool     `json:"pools"`
	Listeners []listener `json:"listeners"`
}
type envelope struct {
	Version             int      `json:"version"`
	Scope               string   `json:"scope"`
	RuntimeSynchronized bool     `json:"runtime_synchronized"`
	Policy              snapshot `json:"policy"`
	Digest              string   `json:"digest"`
}

func list(v []string) []string { return append([]string{}, v...) }
func export(path string) ([]byte, error) {
	c, err := config.Load(path)
	if err != nil {
		return nil, err
	}
	if err = engine.ValidatePortable(c); err != nil {
		return nil, err
	}
	s := snapshot{Policies: []policy{}, Pools: []pool{}, Listeners: []listener{}}
	pools := map[string]config.Pool{}
	policies := map[string]config.Policy{}
	for _, p := range c.Policies {
		policies[p.Name] = p
		action, fallback := p.DefaultAction, p.Fallback
		if action == "" {
			action = "proxy"
		}
		if fallback == "" {
			fallback = "block"
		}
		v := policy{Name: p.Name, DefaultAction: action, Fallback: fallback, Rules: []rule{}}
		for _, r := range p.Rules {
			x := rule{Domain: strings.ToLower(strings.TrimSuffix(r.Domain, ".")), DomainSuffix: strings.ToLower(strings.TrimSuffix(r.DomainSuffix, ".")), Action: r.Action}
			if r.IP != "" {
				a, e := netip.ParseAddr(r.IP)
				if e != nil {
					return nil, e
				}
				x.IP = a.Unmap().String()
			}
			if r.CIDR != "" {
				a, e := netip.ParsePrefix(r.CIDR)
				if e != nil {
					return nil, e
				}
				x.CIDR = a.String()
			}
			v.Rules = append(v.Rules, x)
		}
		s.Policies = append(s.Policies, v)
	}
	for _, p := range c.Pools {
		pools[p.Name] = p
		strategy, affinity := p.Strategy, p.Affinity
		if strategy == "" {
			strategy = "failover"
		}
		if affinity == "" {
			affinity = "source-ip"
		}
		s.Pools = append(s.Pools, pool{p.Name, strategy, affinity, p.StickyStrict, p.StickyTTLSeconds, p.StickyMaxEntries})
	}
	for _, l := range c.Listeners {
		fallback := "block"
		if engine.AllowsDirectFallback(policies[l.Policy], pools[l.Pool]) {
			fallback = "direct"
		}
		s.Listeners = append(s.Listeners, listener{l.Name, l.Type, l.Pool, l.Policy, l.UDP, list(l.AllowedSources), list(l.TUNAddress), list(l.TUNRoutes), fallback})
	}
	canonical, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(canonical)
	return json.Marshal(envelope{1, "portable_config", false, s, fmt.Sprintf("sha256:%x", hash)})
}
func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: hurdly-policy CONFIG")
		os.Exit(2)
	}
	data, err := export(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid portable configuration")
		os.Exit(1)
	}
	fmt.Println(string(data))
}
