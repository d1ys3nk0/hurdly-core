// Package routing selects an action independently for each inbound flow.
package routing

import (
	"fmt"
	"net"
	"net/netip"
	"strings"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

type Decision struct {
	Action, Pool, Inbound, Rule, Destination string
	Generation                               uint64
	AllowDirectFallback                      bool
}

// Decider is the live route selection boundary used by the engine.
type Decider interface {
	Decide(name, destination string) Decision
}
type rule struct {
	domain string
	suffix string
	ip     netip.Addr
	name   string
	prefix netip.Prefix
	action string
}
type policy struct {
	rules               []rule
	fallback            string
	allowDirectFallback bool
}
type inbound struct {
	pool   string
	policy policy
}
type Router struct {
	inbounds   map[string]inbound
	generation uint64
}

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
		compiled := policy{fallback: fallback, allowDirectFallback: p.Fallback == "direct" && (p.KillSwitch == nil || !*p.KillSwitch)}
		for i, r := range p.Rules {
			count := 0
			for _, value := range []string{r.Domain, r.DomainSuffix, r.IP, r.CIDR} {
				if value != "" {
					count++
				}
			}
			if !valid(r.Action) || count != 1 {
				return nil, fmt.Errorf("invalid rule")
			}
			item := rule{domain: strings.ToLower(strings.TrimSuffix(r.Domain, ".")), suffix: strings.ToLower(strings.TrimSuffix(r.DomainSuffix, ".")), name: r.Name, action: r.Action}
			if item.name == "" {
				item.name = fmt.Sprintf("%s:%d", p.Name, i+1)
			}
			for _, domain := range []string{r.Domain, r.DomainSuffix} {
				if domain != "" && (strings.TrimSpace(domain) != domain || strings.ContainsAny(domain, "/ :*")) {
					return nil, fmt.Errorf("invalid rule domain")
				}
			}
			if r.IP != "" {
				var err error
				item.ip, err = netip.ParseAddr(r.IP)
				if err != nil {
					return nil, fmt.Errorf("invalid rule IP")
				}
				item.ip = item.ip.Unmap()
			}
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
		return Decision{Action: "block", Destination: strings.ToLower(strings.TrimSuffix(destination, ".")), Generation: r.generation}
	}
	key := strings.ToLower(strings.TrimSuffix(destination, "."))
	host := key
	if h, _, err := net.SplitHostPort(destination); err == nil {
		host = strings.ToLower(strings.TrimSuffix(h, "."))
	}
	ip, err := netip.ParseAddr(host)
	action := in.policy.fallback
	matched := ""
	for _, rule := range in.policy.rules {
		if (rule.domain != "" && host == rule.domain) || (rule.suffix != "" && (host == rule.suffix || strings.HasSuffix(host, "."+rule.suffix))) || (rule.ip.IsValid() && err == nil && rule.ip == ip.Unmap()) || (rule.prefix.IsValid() && err == nil && rule.prefix.Contains(ip.Unmap())) {
			action = rule.action
			matched = rule.name
			break
		}
	}
	if action == "proxy" {
		return Decision{Action: action, Pool: in.pool, Inbound: name, Rule: matched, Destination: key, Generation: r.generation, AllowDirectFallback: in.policy.allowDirectFallback}
	}
	return Decision{Action: action, Inbound: name, Rule: matched, Destination: key, Generation: r.generation}
}
func valid(action string) bool { return action == "direct" || action == "block" || action == "proxy" }
