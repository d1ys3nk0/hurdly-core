package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"github.com/d1ys3nk0/hurdly-core/app/internal/selection"
	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/buf"
	singjson "github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

type portableDispatcher struct {
	outbound.Adapter
	router          routing.Decider
	selectors       *selectorRegistry
	onSelected      func(routing.Decision, string)
	out             adapter.OutboundManager
	connections     adapter.ConnectionManager
	pools           map[string]string
	sources         map[string][]netip.Prefix
	inboundPools    map[string]string
	udpEnabled      map[string]bool
	fallbackAllowed map[string]bool
	blocked         *blockedCounters
	fallbackFlows   *fallbackRegistry
	flows           *flowCounters
}

func (d *portableDispatcher) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("unsupported dial")
}
func (d *portableDispatcher) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unsupported packet")
}
func (d *portableDispatcher) NewConnection(ctx context.Context, conn net.Conn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	close = d.trackFlow(ctx, close, false)
	if peer, ok := ctx.Value(httpPeerSourceKey{}).(M.Socksaddr); ok {
		m.Source = peer
	}
	if !sourcePermitted(d.sources[m.Inbound], m.Source.Addr) {
		d.block("source_denied")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("source denied"))
		return
	}

	decision := d.router.Decide(m.Inbound, m.Destination.AddrString())
	if decision.Action == "proxy" && decision.Pool != d.inboundPools[m.Inbound] {
		d.block("pool_unavailable")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	if decision.Action == "proxy" && d.selectors != nil {
		d.selectors.mu.RLock()
		selector := d.selectors.values[decision.Pool]
		var releaseGeneration func()
		hasGeneration := d.selectors.generation != nil
		if selector != nil && d.selectors.generation != nil {
			releaseGeneration, _ = d.selectors.generation.Acquire(func() { _ = conn.Close() })
			if releaseGeneration == nil {
				selector = nil
			}
		}
		if selector == nil {
			d.selectors.mu.RUnlock()
			if releaseGeneration == nil && hasGeneration {
				d.block("generation_unavailable")
				_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
				return
			}
			if d.directFallback(decision) {
				d.directTCP(ctx, conn, m, close, decision)
				return
			}
			d.block("pool_unavailable")
			_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
			return
		}
		candidate, releaseSelection, err := selector.AcquireFlow(selection.Flow{Source: m.Source.Addr, Username: m.User, Destination: m.Destination.AddrString(), Port: m.Destination.Port})
		d.selectors.mu.RUnlock()
		release := func() {
			if releaseSelection != nil {
				releaseSelection()
			}
			if releaseGeneration != nil {
				releaseGeneration()
			}
		}
		if err != nil {
			release()
			if errors.Is(err, selection.ErrUnavailable) && d.directFallback(decision) {
				d.directTCP(ctx, conn, m, close, decision)
				return
			}
			if errors.Is(err, selection.ErrRestricted) {
				d.block("selection_restricted")
			} else {
				d.block("pool_unavailable")
			}
			_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
			return
		}
		stop := context.AfterFunc(ctx, func() { _ = conn.Close(); release() })
		onClose := func(err error) {
			stop()
			release()
			if close != nil {
				close(err)
			}
		}
		err = candidate.WithOutbound(func(target adapter.Outbound) {
			d.connections.NewConnection(ctx, target, conn, m, onClose)
		})
		if err != nil {
			d.block("target_unavailable")
			_ = N.CloseOnHandshakeFailure(conn, onClose, errors.New("route unavailable"))
		} else if d.onSelected != nil {
			d.onSelected(decision, candidate.ID())
		}
		return
	}
	tag := ""
	switch decision.Action {
	case "direct":
		tag = "hurdly-direct"
	case "proxy":
		tag = d.pools[decision.Pool]
	}
	target, ok := d.out.Outbound(tag)
	if !ok || tag == "" {
		if decision.Action == "proxy" && d.directFallback(decision) {
			d.directTCP(ctx, conn, m, close, decision)
			return
		}
		if decision.Action == "proxy" {
			d.block("pool_unavailable")
		} else {
			d.block("policy_blocked")
		}
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	if decision.Action == "direct" {
		close = d.trackDirect(ctx, close)
	}
	d.connections.NewConnection(ctx, target, conn, m, close)
}

type flowCounters struct{ tcp, udp, direct atomic.Int64 }

func (d *portableDispatcher) trackDirect(ctx context.Context, close N.CloseHandlerFunc) N.CloseHandlerFunc {
	if d.flows == nil {
		return close
	}
	return trackCounter(ctx, close, &d.flows.direct)
}

func (d *portableDispatcher) trackFlow(ctx context.Context, close N.CloseHandlerFunc, udp bool) N.CloseHandlerFunc {
	if d.flows == nil {
		return close
	}
	counter := &d.flows.tcp
	if udp {
		counter = &d.flows.udp
	}
	return trackCounter(ctx, close, counter)
}

func trackCounter(ctx context.Context, close N.CloseHandlerFunc, counter *atomic.Int64) N.CloseHandlerFunc {
	counter.Add(1)
	var once sync.Once
	finish := func() { once.Do(func() { counter.Add(-1) }) }
	stop := context.AfterFunc(ctx, finish)
	return func(err error) {
		stop()
		finish()
		if close != nil {
			close(err)
		}
	}
}

type blockedCounters struct {
	onChange func()
	mu       sync.Mutex
	values   map[string]uint64
	udp      map[string]uint64
}

func (d *portableDispatcher) block(reason string) {
	d.blocked.record(reason)
}

func (d *portableDispatcher) blockUDP(pool, reason string) {
	if b := d.blocked; b != nil {
		b.mu.Lock()
		if b.udp == nil {
			b.udp = make(map[string]uint64)
		}
		b.udp[pool]++
		b.mu.Unlock()
	}
	d.block(reason)
}

func (b *blockedCounters) record(reason string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values[reason]++
	if b.onChange != nil {
		b.onChange()
	}
}
func (d *portableDispatcher) directFallback(v routing.Decision) bool {
	return v.AllowDirectFallback && d.fallbackAllowed[v.Inbound]
}
func (d *portableDispatcher) directTCP(ctx context.Context, conn net.Conn, m adapter.InboundContext, close N.CloseHandlerFunc, decision routing.Decision) {
	close, ok := d.registerFallback(decision, func() { _ = conn.Close() }, close)
	if !ok {
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	if target, ok := d.out.Outbound("hurdly-direct"); ok {
		d.connections.NewConnection(ctx, target, conn, m, close)
		return
	}
	d.block("direct_unavailable")
	_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
}
func (d *portableDispatcher) directUDP(ctx context.Context, conn N.PacketConn, m adapter.InboundContext, close N.CloseHandlerFunc, decision routing.Decision) {
	close, ok := d.registerFallback(decision, func() { _ = conn.Close() }, close)
	if !ok {
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	if target, ok := d.out.Outbound("hurdly-direct"); ok {
		d.connections.NewPacketConnection(ctx, target, conn, m, close)
		return
	}
	d.block("direct_unavailable")
	_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
}

// fallbackRegistry fences fallback registration against policy reload.
type fallbackRegistry struct {
	onChange    func()
	activations uint64
	gate        sync.Mutex
	mu          sync.Mutex
	next        uint64
	flows       map[uint64]func()
}

func (d *portableDispatcher) registerFallback(decision routing.Decision, shutdown func(), close N.CloseHandlerFunc) (N.CloseHandlerFunc, bool) {
	if d.fallbackFlows == nil {
		return close, true
	}
	f := d.fallbackFlows
	f.gate.Lock()
	defer f.gate.Unlock()
	f.mu.Lock()
	current := d.router.Decide(decision.Inbound, decision.Destination)
	if current.Generation != decision.Generation || current.Action != "proxy" || !d.directFallback(current) {
		f.mu.Unlock()
		return close, false
	}
	if len(f.flows) == 0 {
		f.activations++
		if f.onChange != nil {
			f.onChange()
		}
	}
	f.next++
	id := f.next
	f.flows[id] = shutdown
	f.mu.Unlock()
	return func(err error) {
		f.mu.Lock()
		_, exists := f.flows[id]
		delete(f.flows, id)
		if exists && len(f.flows) == 0 && f.onChange != nil {
			f.onChange()
		}
		f.mu.Unlock()
		if close != nil {
			close(err)
		}
	}, true
}

// AllowsDirectFallback is the common policy and pool restriction used by dispatch and status.
func AllowsDirectFallback(policy config.Policy, pool config.Pool) bool {
	return policy.Fallback == "direct" && (policy.KillSwitch == nil || !*policy.KillSwitch) && poolAllowsDirectFallback(pool)
}

func poolAllowsDirectFallback(pool config.Pool) bool {
	return pool.Strategy != "manual" && !pool.StickyStrict
}

// destinationPacketConn binds an association to its first routed destination.
// Subsequent destinations must establish a new association.
type destinationPacketConn struct {
	N.PacketConn
	destination M.Socksaddr
}

func (c *destinationPacketConn) ReadPacket(b *buf.Buffer) (M.Socksaddr, error) {
	for {
		destination, err := c.PacketConn.ReadPacket(b)
		if err != nil || destination == c.destination {
			return destination, err
		}
		b.Reset()
	}
}

func (d *portableDispatcher) NewPacketConnection(ctx context.Context, conn N.PacketConn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	close = d.trackFlow(ctx, close, true)
	if !d.udpEnabled[m.Inbound] {
		d.block("udp_disabled")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("UDP disabled"))
		return
	}
	if peer, ok := ctx.Value(httpPeerSourceKey{}).(M.Socksaddr); ok {
		m.Source = peer
	}
	if !sourcePermitted(d.sources[m.Inbound], m.Source.Addr) {
		d.block("source_denied")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("source denied"))
		return
	}
	decision := d.router.Decide(m.Inbound, m.Destination.AddrString())
	conn = &destinationPacketConn{PacketConn: conn, destination: m.Destination}
	if decision.Action == "proxy" {
		if decision.Pool != d.inboundPools[m.Inbound] || d.selectors == nil {
			if decision.Pool == d.inboundPools[m.Inbound] && d.selectors == nil && d.directFallback(decision) {
				d.directUDP(ctx, conn, m, close, decision)
				return
			}
			d.blockUDP(decision.Pool, "pool_unavailable")
			_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
			return
		}
		d.selectors.mu.RLock()
		selector := d.selectors.values[decision.Pool]
		var releaseGeneration func()
		hasGeneration := d.selectors.generation != nil
		if selector != nil && d.selectors.generation != nil {
			releaseGeneration, _ = d.selectors.generation.Acquire(func() { _ = conn.Close() })
			if releaseGeneration == nil {
				selector = nil
			}
		}
		if selector == nil {
			d.selectors.mu.RUnlock()
			if releaseGeneration == nil && hasGeneration {
				d.blockUDP(decision.Pool, "generation_unavailable")
				_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
				return
			}
			if d.directFallback(decision) {
				d.directUDP(ctx, conn, m, close, decision)
				return
			}
			d.blockUDP(decision.Pool, "pool_unavailable")
			_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
			return
		}
		candidate, releaseSelection, err := selector.AcquireFlow(selection.Flow{Source: m.Source.Addr, Username: m.User, Destination: m.Destination.AddrString(), Port: m.Destination.Port, UDP: true})
		d.selectors.mu.RUnlock()
		release := func() {
			if releaseSelection != nil {
				releaseSelection()
			}
			if releaseGeneration != nil {
				releaseGeneration()
			}
		}
		if err != nil {
			release()
			if errors.Is(err, selection.ErrUnavailable) && d.directFallback(decision) {
				d.directUDP(ctx, conn, m, close, decision)
				return
			}
			if errors.Is(err, selection.ErrRestricted) {
				d.blockUDP(decision.Pool, "selection_restricted")
			} else {
				d.blockUDP(decision.Pool, "pool_unavailable")
			}
			_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
			return
		}
		stop := context.AfterFunc(ctx, func() { _ = conn.Close(); release() })
		onClose := func(err error) {
			stop()
			release()
			if close != nil {
				close(err)
			}
		}
		err = candidate.WithOutbound(func(target adapter.Outbound) { d.connections.NewPacketConnection(ctx, target, conn, m, onClose) })
		if err != nil {
			d.block("target_unavailable")
			_ = N.CloseOnHandshakeFailure(conn, onClose, errors.New("route unavailable"))
		} else if d.onSelected != nil {
			d.onSelected(decision, candidate.ID())
		}
		return
	}
	if decision.Action != "direct" {
		d.block("policy_blocked")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	target, ok := d.out.Outbound("hurdly-direct")
	if !ok {
		d.block("direct_unavailable")
		_ = N.CloseOnHandshakeFailure(conn, close, errors.New("route unavailable"))
		return
	}
	d.connections.NewPacketConnection(ctx, target, conn, m, d.trackDirect(ctx, close))
}

// ValidatePortable checks settings required before activation without opening devices.
func ValidatePortable(c *config.Config) error {
	if _, err := routing.New(c); err != nil {
		return err
	}
	for _, p := range c.Policies {
		if p.Fallback != "" && p.Fallback != "block" && p.Fallback != "direct" || p.Fallback == "direct" && p.KillSwitch != nil && *p.KillSwitch {
			return errors.New("invalid fallback policy")
		}
	}
	seenTUN := false
	for _, l := range c.Listeners {
		if err := l.ValidateUDPRelay(); err != nil {
			return err
		}
		if l.Type == "tun" {
			if seenTUN || l.Authentication || len(l.Users) > 0 || len(l.AllowedSources) > 0 || len(l.TUNAddress) == 0 || len(l.TUNRoutes) == 0 {
				return errors.New("TUN requires one address and route configuration")
			}
			seenTUN = true
			for _, p := range append(append([]string{}, l.TUNAddress...), l.TUNRoutes...) {
				if _, err := netip.ParsePrefix(p); err != nil {
					return errors.New("invalid TUN prefix")
				}
			}
			continue
		}
		if l.Type != "http" && l.Type != "socks5" {
			return errors.New("unsupported listener")
		}
		if l.Authentication && len(l.Users) == 0 {
			return errors.New("authenticated listener requires users")
		}
		if !l.Authentication && len(l.AllowedSources) == 0 {
			return errors.New("unauthenticated listener requires source restrictions")
		}
		for _, p := range l.AllowedSources {
			if _, err := netip.ParsePrefix(p); err != nil {
				return errors.New("invalid source restriction")
			}
		}
		_, port, err := net.SplitHostPort(l.Listen)
		if err != nil {
			return errors.New("invalid listener")
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errors.New("invalid listener")
		}
	}
	return nil
}

// PortableOptions injects a live policy decider and observes outbound handoffs.
type selectorRegistry struct {
	mu         sync.RWMutex
	values     map[string]*selection.Selector
	generation *flowGeneration
}

type PortableOptions struct {
	blocked       *blockedCounters
	fallbackFlows *fallbackRegistry
	flows         *flowCounters
	Decider       routing.Decider
	OnSelected    func(routing.Decision, string)
	OnStateChange func()
}

// StartPortable starts with caller-supplied static pool exits.
func StartPortable(ctx context.Context, c *config.Config, poolExits map[string]json.RawMessage) (*box.Box, error) {
	return startPortable(ctx, c, poolExits, nil, PortableOptions{})
}

func startPortable(ctx context.Context, c *config.Config, poolExits map[string]json.RawMessage, selectors *selectorRegistry, options PortableOptions) (*box.Box, error) {
	if err := ValidatePortable(c); err != nil {
		return nil, err
	}
	router, err := routing.New(c)
	if err != nil {
		return nil, err
	}
	var decider routing.Decider = router
	if options.Decider != nil {
		decider = options.Decider
	}
	inbounds := make([]any, 0, len(c.Listeners))
	sources := map[string][]netip.Prefix{}
	inboundPools := map[string]string{}
	udpEnabled := map[string]bool{}
	fallbackAllowed := map[string]bool{}
	for _, l := range c.Listeners {
		for _, p := range c.Pools {
			if p.Name == l.Pool && poolAllowsDirectFallback(p) {
				fallbackAllowed[l.Name] = true
			}
		}
	}
	// Static exits without a configured pool have no affinity or pinning.
	if selectors == nil {
		for _, l := range c.Listeners {
			if _, ok := fallbackAllowed[l.Name]; !ok {
				found := false
				for _, p := range c.Pools {
					if p.Name == l.Pool {
						found = true
					}
				}
				if !found {
					fallbackAllowed[l.Name] = true
				}
			}
		}
	}
	hasTUN := false
	for _, l := range c.Listeners {
		inboundPools[l.Name] = l.Pool
		udpEnabled[l.Name] = l.UDP
		if l.Type == "tun" {
			if hasTUN || l.Authentication || len(l.Users) > 0 || len(l.AllowedSources) > 0 || len(l.TUNAddress) == 0 || len(l.TUNRoutes) == 0 {
				return nil, errors.New("TUN requires one address and route configuration")
			}
			for _, prefix := range append(append([]string{}, l.TUNAddress...), l.TUNRoutes...) {
				if _, err := netip.ParsePrefix(prefix); err != nil {
					return nil, errors.New("invalid TUN prefix")
				}
			}
			hasTUN = true
			tun := map[string]any{"type": "tun", "tag": l.Name, "address": l.TUNAddress, "auto_route": true, "route_address": l.TUNRoutes}
			if l.UDPTimeoutSeconds > 0 {
				tun["udp_timeout"] = l.UDPTimeoutSeconds
			}
			inbounds = append(inbounds, tun)
			continue
		}
		if l.Type != "http" && l.Type != "socks5" {
			return nil, errors.New("unsupported listener")
		}
		if l.Authentication && len(l.Users) == 0 {
			return nil, errors.New("authenticated listener requires users")
		}
		if !l.Authentication && len(l.AllowedSources) == 0 {
			return nil, errors.New("unauthenticated listener requires source restrictions")
		}
		for _, s := range l.AllowedSources {
			p, e := netip.ParsePrefix(s)
			if e != nil {
				return nil, errors.New("invalid source restriction")
			}
			sources[l.Name] = append(sources[l.Name], p)
		}
		host, port, e := net.SplitHostPort(l.Listen)
		if e != nil {
			return nil, errors.New("invalid listener")
		}
		n, e := strconv.Atoi(port)
		if e != nil || n < 1 || n > 65535 {
			return nil, errors.New("invalid listener")
		}
		kind := l.Type
		if kind == "socks5" {
			kind = "socks"
			if l.UDPRelay != nil {
				kind = "hurdly-socks-relay"
			}
		}
		in := map[string]any{"type": kind, "tag": l.Name, "listen": host, "listen_port": n}
		if l.UDPTimeoutSeconds > 0 {
			in["udp_timeout"] = l.UDPTimeoutSeconds
		}
		if l.UDPRelay != nil {
			in["relay_port_start"] = l.UDPRelay.PortStart
			in["relay_port_end"] = l.UDPRelay.PortEnd
			in["relay_advertise_address"] = l.UDPRelay.AdvertiseAddress
		}
		if l.Authentication {
			in["users"] = l.Users
		}
		inbounds = append(inbounds, in)
	}
	outbounds := []any{map[string]any{"type": "hurdly-dispatch", "tag": "hurdly-dispatch"}, map[string]any{"type": "direct", "tag": "hurdly-direct"}}
	poolTags := map[string]string{}
	names := make([]string, 0, len(poolExits))
	for name := range poolExits {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		var value map[string]any
		if json.Unmarshal(poolExits[name], &value) != nil || value == nil {
			return nil, errors.New("invalid pool exit")
		}
		kind, _ := value["type"].(string)
		if kind != "http" && kind != "socks" {
			return nil, errors.New("unsupported pool exit")
		}
		for _, key := range []string{"detour", "bind_interface", "routing_mark", "network_strategy", "network_type", "fallback_network_type"} {
			if _, ok := value[key]; ok {
				return nil, errors.New("pool dialer override unsupported")
			}
		}
		tag := fmt.Sprintf("hurdly-pool-%d", i)
		value["tag"] = tag
		outbounds = append(outbounds, value)
		poolTags[name] = tag
	}
	data, err := json.Marshal(map[string]any{"log": map[string]any{"disabled": true}, "inbounds": inbounds, "outbounds": outbounds, "route": map[string]any{"final": "hurdly-dispatch", "auto_detect_interface": hasTUN}})
	if err != nil {
		return nil, errors.New("invalid portable configuration")
	}
	registry := include.OutboundRegistry()
	outbound.Register[struct{}](registry, "hurdly-dispatch", func(ctx context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ struct{}) (adapter.Outbound, error) {
		return &portableDispatcher{Adapter: outbound.NewAdapter("hurdly-dispatch", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil), router: decider, selectors: selectors, onSelected: options.OnSelected, out: service.FromContext[adapter.OutboundManager](ctx), connections: service.FromContext[adapter.ConnectionManager](ctx), pools: poolTags, sources: sources, inboundPools: inboundPools, udpEnabled: udpEnabled, fallbackAllowed: fallbackAllowed, blocked: options.blocked, fallbackFlows: options.fallbackFlows, flows: options.flows}, nil
	})
	inboundRegistry := include.InboundRegistry()
	registerPortableHTTPInbound(inboundRegistry, sources, options.blocked)
	registerSOCKSUDPRelayInbound(inboundRegistry)
	ctx = box.Context(service.ExtendContext(ctx), inboundRegistry, registry, include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	opts, err := singjson.UnmarshalExtendedContext[option.Options](ctx, data)
	if err != nil {
		return nil, errors.New("invalid engine options")
	}
	instance, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		return nil, errors.New("cannot construct portable engine")
	}
	if err = instance.Start(); err != nil {
		_ = instance.Close()
		return nil, errors.New("cannot start portable engine")
	}
	return instance, nil
}
