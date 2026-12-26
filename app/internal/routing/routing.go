// Package routing selects an action independently for each inbound flow.
package routing

import (
	"fmt"
	"net/netip"
	"strings"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
)

type Decision struct{ Action, Pool string }
type rule struct {
	domain string
	prefix netip.Prefix
	action string
}
type policy struct {
	rules    []rule
	fallback string
}
type inbound struct {
	pool   string
	policy policy
}
type Router struct{ inbounds map[string]inbound }

// New compiles an immutable routing snapshot. Pool membership is deliberately
// absent: a proxy decision names only the pool associated with its inbound.
func New(c *config.Config) (*Router, error) {
	if c == nil {
		return nil, fmt.Errorf("missing configuration")
	}
	policies := make(map[string]policy, len(c.Policies))
	for _, p := range c.Policies {
		if p.Name == "" {
			return nil, fmt.Errorf("missing policy name")
		}
		if _, ok := policies[p.Name]; ok {
			return nil, fmt.Errorf("duplicate policy")
		}
		fallback := p.DefaultAction
		if fallback == "" {
			fallback = "proxy"
		}
		if !valid(fallback) {
			return nil, fmt.Errorf("invalid default action")
		}
		compiled := policy{fallback: fallback}
		for _, r := range p.Rules {
			if !valid(r.Action) || (r.Domain == "") == (r.CIDR == "") {
				return nil, fmt.Errorf("invalid rule")
			}
			item := rule{domain: strings.ToLower(strings.TrimSuffix(r.Domain, ".")), action: r.Action}
			if r.CIDR != "" {
				var err error
				item.prefix, err = netip.ParsePrefix(r.CIDR)
				if err != nil {
					return nil, fmt.Errorf("invalid rule prefix")
				}
			}
			compiled.rules = append(compiled.rules, item)
		}
		policies[p.Name] = compiled
	}
	result := &Router{inbounds: make(map[string]inbound, len(c.Listeners))}
	for _, l := range c.Listeners {
		p, ok := policies[l.Policy]
		if !ok || l.Name == "" || l.Pool == "" {
			return nil, fmt.Errorf("invalid inbound reference")
		}
		if _, ok = result.inbounds[l.Name]; ok {
			return nil, fmt.Errorf("duplicate inbound")
		}
		result.inbounds[l.Name] = inbound{pool: l.Pool, policy: p}
	}
	return result, nil
}

// Decide applies the first matching rule; unknown inbounds fail closed.
func (r *Router) Decide(name, destination string) Decision {
	in, ok := r.inbounds[name]
	if !ok {
		return Decision{Action: "block"}
	}
	host := strings.ToLower(strings.TrimSuffix(destination, "."))
	ip, err := netip.ParseAddr(host)
	action := in.policy.fallback
	for _, rule := range in.policy.rules {
		if (rule.domain != "" && host == rule.domain) || (rule.prefix.IsValid() && err == nil && rule.prefix.Contains(ip.Unmap())) {
			action = rule.action
			break
		}
	}
	if action == "proxy" {
		return Decision{Action: action, Pool: in.pool}
	}
	return Decision{Action: action}
}
func valid(action string) bool { return action == "direct" || action == "block" || action == "proxy" }
