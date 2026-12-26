package flowproof

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
	"github.com/sagernet/sing/service"
)

type udpDispatcher struct{ *dispatcher }

func (d *udpDispatcher) NewPacketConnection(ctx context.Context, conn N.PacketConn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	exit := "udp-a"
	if m.User == "bob" {
		exit = "udp-b"
	}
	d.events <- event{metadata: m, exit: exit}
	target, ok := d.out.Outbound(exit)
	if !ok {
		panic("missing UDP exit")
	}
	d.connections.NewPacketConnection(ctx, target, conn, m, func(err error) {
		d.events <- event{metadata: m, exit: exit, closed: true, err: err}
		if close != nil {
			close(err)
		}
	})
}

func TestSOCKSUDPFlows(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fixture uses Linux loopback aliases")
	}
	echo, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		buf := make([]byte, 128)
		for {
			_, peer, e := echo.ReadFrom(buf)
			if e != nil {
				return
			}
			echo.WriteTo([]byte(peer.(*net.UDPAddr).IP.String()), peer)
		}
	}()
	reservation := reserve(t)
	listen := reservation.Addr().(*net.TCPAddr).Port
	cfg := fmt.Sprintf(`{"log":{"disabled":true},"inbounds":[{"type":"socks","tag":"socks-in","udp_timeout":"5s","listen":"127.0.0.1","listen_port":%d,"users":[{"username":"alice","password":"pw"},{"username":"bob","password":"pw"}]}],"outbounds":[{"type":"proof-udp","tag":"dispatch"},{"type":"direct","tag":"udp-a","inet4_bind_address":"127.0.0.2"},{"type":"direct","tag":"udp-b","inet4_bind_address":"127.0.0.3"}]}`, listen)
	events := make(chan event, 16)
	registry := include.OutboundRegistry()
	outbound.Register[struct{}](registry, "proof-udp", func(ctx context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ struct{}) (adapter.Outbound, error) {
		return &udpDispatcher{&dispatcher{Adapter: outbound.NewAdapter("proof-udp", tag, []string{N.NetworkUDP}, nil), out: service.FromContext[adapter.OutboundManager](ctx), connections: service.FromContext[adapter.ConnectionManager](ctx), events: events}}, nil
	})
	ctx := box.Context(service.ExtendContext(context.Background()), include.InboundRegistry(), registry, include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	opts, err := json.UnmarshalExtendedContext[option.Options](ctx, []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	instance, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	reservation.Close()
	if err = instance.Start(); err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	destination := M.ParseSocksaddr(echo.LocalAddr().String())
	server := M.ParseSocksaddr(fmt.Sprintf("127.0.0.1:%d", listen))
	open := func(user string) net.Conn {
		c, err := socks.NewClient(N.SystemDialer, server, socks.Version5, user, "pw").DialContext(context.Background(), N.NetworkUDP, destination)
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(5 * time.Second))
		return c
	}
	exchangeUDP := func(c net.Conn, want string) {
		if _, err := c.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 128)
		n, err := c.Read(b)
		if err != nil {
			t.Fatal(err)
		}
		if string(b[:n]) != want {
			t.Fatalf("UDP reply %q, want %q", b[:n], want)
		}
	}
	a := open("alice")
	defer a.Close()
	exchangeUDP(a, "127.0.0.2")
	first := next(t, events)
	b := open("bob")
	defer b.Close()
	exchangeUDP(b, "127.0.0.3")
	second := next(t, events)
	exchangeUDP(a, "127.0.0.2")
	if first.metadata.User != "alice" || second.metadata.User != "bob" || first.metadata.Inbound != "socks-in" || second.metadata.Inbound != "socks-in" {
		t.Fatalf("UDP metadata: %+v %+v", first, second)
	}
	b.Close()
	if x := next(t, events); !x.closed || x.metadata.User != "bob" {
		t.Fatalf("UDP control close: %+v", x)
	}
	if x := next(t, events); !x.closed || x.metadata.User != "alice" {
		t.Fatalf("UDP idle expiry: %+v", x)
	}

}
