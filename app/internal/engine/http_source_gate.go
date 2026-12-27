package engine

import (
	"context"
	"errors"
	"net"
	"net/netip"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	boxhttp "github.com/sagernet/sing-box/protocol/http"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type httpPeerSourceKey struct{}

type httpSourceGate struct {
	adapter.TCPInjectableInbound
	listener *listener.Listener
	prefixes []netip.Prefix
	blocked  *blockedCounters
}

func registerPortableHTTPInbound(registry *inbound.Registry, sources map[string][]netip.Prefix, blocked *blockedCounters) {
	inbound.Register(registry, C.TypeHTTP, func(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.HTTPMixedInboundOptions) (adapter.Inbound, error) {
		proxy, err := boxhttp.NewInbound(ctx, router, logger, tag, options)
		if err != nil || len(sources[tag]) == 0 {
			return proxy, err
		}
		injectable, ok := proxy.(adapter.TCPInjectableInbound)
		if !ok {
			return nil, errors.New("HTTP inbound must support TCP injection")
		}
		gate := &httpSourceGate{TCPInjectableInbound: injectable, prefixes: sources[tag], blocked: blocked}
		gate.listener = listener.New(listener.Options{
			Context: ctx, Logger: logger, Network: []string{N.NetworkTCP},
			Listen: options.ListenOptions, ConnectionHandler: gate,
		})
		return gate, nil
	})
}

func (g *httpSourceGate) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	// The portable HTTP inbound has no TLS or system proxy configuration.
	// The gate owns its listener and serves authorized connections through sing-box.
	if err := g.listener.Start(); err != nil {
		return err
	}
	scope.Add(g.listener.Close)
	return nil
}

func (g *httpSourceGate) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	peer := M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap()
	if !sourcePermitted(g.prefixes, peer.Addr) {
		g.blocked.record("source_denied")
		_ = N.CloseOnHandshakeFailure(conn, onClose, errors.New("source denied"))
		return
	}
	// The HTTP parser can replace metadata.Source with forwarded header values.
	// Carry the socket peer to the dispatcher for CIDR enforcement and pool selection.
	ctx = context.WithValue(ctx, httpPeerSourceKey{}, peer)
	g.TCPInjectableInbound.NewConnection(ctx, conn, metadata, onClose)
}

func sourcePermitted(prefixes []netip.Prefix, address netip.Addr) bool {
	if len(prefixes) == 0 {
		return true
	}
	address = address.Unmap().WithZone("")
	for _, prefix := range prefixes {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}
