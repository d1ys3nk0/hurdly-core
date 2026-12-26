package engine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/uot"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/auth"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
)

const socksUDPRelayType = "hurdly-socks-relay"

type socksUDPRelayOptions struct {
	option.SocksInboundOptions
	RelayPortStart        uint16 `json:"relay_port_start"`
	RelayPortEnd          uint16 `json:"relay_port_end"`
	RelayAdvertiseAddress string `json:"relay_advertise_address"`
}

func registerSOCKSUDPRelayInbound(registry *inbound.Registry) {
	inbound.Register(registry, socksUDPRelayType, newSOCKSUDPRelayInbound)
}

func validRelayAddress(ip net.IP) bool {
	return ip != nil && !ip.IsUnspecified() && !ip.IsMulticast() && (ip.IsGlobalUnicast() || ip.IsLoopback())
}

type relayPacketListener struct {
	start, end uint16
	advertise  net.IP
}
type advertisedPacketConn struct {
	net.PacketConn
	address net.Addr
}

func (c *advertisedPacketConn) LocalAddr() net.Addr { return c.address }

func (l *relayPacketListener) ListenPacket(cfg net.ListenConfig, ctx context.Context, network, address string) (net.PacketConn, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ip := net.ParseIP(host)
	if ip == nil || l.start == 0 || l.end < l.start || int(l.end)-int(l.start) >= 256 || !validRelayAddress(l.advertise) || (ip.To4() != nil) != (l.advertise.To4() != nil) {
		return nil, errors.New("invalid UDP relay address or range")
	}
	var last error
	for port := int(l.start); port <= int(l.end); port++ {
		conn, err := cfg.ListenPacket(ctx, network, net.JoinHostPort(host, strconv.Itoa(port)))
		if err == nil {
			return &advertisedPacketConn{PacketConn: conn, address: &net.UDPAddr{IP: l.advertise, Port: port}}, nil
		}
		last = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, fmt.Errorf("UDP relay range exhausted: %w", last)
}

type socksUDPRelayInbound struct {
	inbound.Adapter
	router        adapter.ConnectionRouterEx
	logger        log.ContextLogger
	listener      *listener.Listener
	authenticator *auth.Authenticator
	udpTimeout    time.Duration
	relay         relayPacketListener
}

func newSOCKSUDPRelayInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options socksUDPRelayOptions) (adapter.Inbound, error) {
	advertise := net.ParseIP(options.RelayAdvertiseAddress)
	if !validRelayAddress(advertise) || options.RelayPortStart == 0 || options.RelayPortEnd < options.RelayPortStart || int(options.RelayPortEnd)-int(options.RelayPortStart) >= 256 {
		return nil, errors.New("invalid UDP relay address or range")
	}
	timeout := time.Duration(options.UDPTimeout)
	if timeout == 0 {
		timeout = C.UDPTimeout
	}
	h := &socksUDPRelayInbound{Adapter: inbound.NewAdapter(socksUDPRelayType, tag), router: uot.NewRouter(router, logger), logger: logger, authenticator: auth.NewAuthenticator(options.Users), udpTimeout: timeout, relay: relayPacketListener{start: options.RelayPortStart, end: options.RelayPortEnd, advertise: advertise}}
	h.listener = listener.New(listener.Options{Context: ctx, Logger: logger, Network: []string{N.NetworkTCP}, Listen: options.ListenOptions, ConnectionHandler: h})
	return h, nil
}
func (h *socksUDPRelayInbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := h.listener.Start(); err != nil {
		return err
	}
	scope.Add(h.listener.Close)
	return nil
}
func (h *socksUDPRelayInbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	err := socks.HandleConnectionEx(ctx, conn, bufio.NewReader(conn), h.authenticator, adapter.NewUpstreamHandler(metadata, h.newUserConnection, h.streamUserPacketConnection), &h.relay, h.udpTimeout, metadata.Source, onClose)
	N.CloseOnHandshakeFailure(conn, onClose, err)
	if err != nil {
		if E.IsClosedOrCanceled(err) {
			h.logger.DebugContext(ctx, "connection closed: ", err)
		} else {
			h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source))
		}
	}
}
func (h *socksUDPRelayInbound) newUserConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	metadata.Inbound, metadata.InboundType = h.Tag(), h.Type()
	if user, ok := auth.UserFromContext[string](ctx); ok {
		metadata.User = user
	}
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}
func (h *socksUDPRelayInbound) streamUserPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	metadata.Inbound, metadata.InboundType = h.Tag(), h.Type()
	metadata.OriginDestination = M.SocksaddrFromNet(conn.LocalAddr()).Unwrap()
	if user, ok := auth.UserFromContext[string](ctx); ok {
		metadata.User = user
	}
	h.router.RoutePacketConnectionEx(ctx, conn, metadata, onClose)
}
