package engine

import (
	"context"
	"fmt"
	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
	singjson "github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/protocol/socks"
	"github.com/sagernet/sing/protocol/socks/socks5"
	"github.com/sagernet/sing/service"
	"net"
	"strconv"
	"testing"
	"time"
)

func TestRelayPortRangeExhaustionAndReuse(t *testing.T) {
	probe, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).Port
	probe.Close()
	relay := relayPacketListener{start: uint16(port), end: uint16(port), advertise: net.ParseIP("127.0.0.1")}
	first, err := relay.ListenPacket(net.ListenConfig{}, context.Background(), "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if got := first.LocalAddr().String(); got != net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) {
		t.Fatalf("advertised address: %s", got)
	}
	if _, err := relay.ListenPacket(net.ListenConfig{}, context.Background(), "udp4", "127.0.0.1:0"); err == nil {
		t.Fatal("expected range exhaustion")
	}
	first.Close()
	second, err := relay.ListenPacket(net.ListenConfig{}, context.Background(), "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}

func TestRelayInboundAssociations(t *testing.T) {
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcpPort := tcp.Addr().(*net.TCPAddr).Port
	tcp.Close()
	// Reserve two adjacent available ports for the fixture.
	var start int
	for i := 0; i < 100; i++ {
		a, e := net.ListenPacket("udp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		p := a.LocalAddr().(*net.UDPAddr).Port
		if p < 65535 {
			b, e := net.ListenPacket("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(p+1)))
			if e == nil {
				b.Close()
				start = p
				a.Close()
				break
			}
		}
		a.Close()
	}
	if start == 0 {
		t.Fatal("no adjacent UDP ports")
	}
	registry := include.InboundRegistry()
	registerSOCKSUDPRelayInbound(registry)
	ctx := box.Context(service.ExtendContext(context.Background()), registry, include.OutboundRegistry(), include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	raw := fmt.Sprintf(`{"log":{"disabled":true},"inbounds":[{"type":"hurdly-socks-relay","listen":"127.0.0.1","listen_port":%d,"users":[{"username":"alice","password":"pw"}],"relay_port_start":%d,"relay_port_end":%d,"relay_advertise_address":"127.0.0.1"}],"outbounds":[{"type":"direct"}]}`, tcpPort, start, start+1)
	opts, err := singjson.UnmarshalExtendedContext[option.Options](ctx, []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	instance, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	if err = instance.Start(); err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	open := func() (net.Conn, socks5.Response) {
		c, e := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", tcpPort), time.Second)
		if e != nil {
			t.Fatal(e)
		}
		c.SetDeadline(time.Now().Add(3 * time.Second))
		response, e := socks.ClientHandshake5(c, socks5.CommandUDPAssociate, M.ParseSocksaddr("127.0.0.1:0"), "alice", "pw")
		if e != nil {
			c.Close()
			t.Fatal(e)
		}
		return c, response
	}
	a, ar := open()
	defer a.Close()
	b, br := open()
	defer b.Close()
	if ar.Bind.Addr.String() != "127.0.0.1" || br.Bind.Addr.String() != "127.0.0.1" || ar.Bind.Port == br.Bind.Port || int(ar.Bind.Port) < start || int(ar.Bind.Port) > start+1 || int(br.Bind.Port) < start || int(br.Bind.Port) > start+1 {
		t.Fatalf("unexpected relay addresses: %v %v", ar.Bind, br.Bind)
	}
	target, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	go func() {
		buf := make([]byte, 128)
		for {
			n, addr, e := target.ReadFrom(buf)
			if e != nil {
				return
			}
			_, _ = target.WriteTo(buf[:n], addr)
		}
	}()
	for _, resp := range []socks5.Response{ar, br} {
		u, e := net.DialUDP("udp4", nil, resp.Bind.UDPAddr())
		if e != nil {
			t.Fatal(e)
		}
		u.SetDeadline(time.Now().Add(2 * time.Second))
		p := target.LocalAddr().(*net.UDPAddr).Port
		_, e = u.Write([]byte{0, 0, 0, 1, 127, 0, 0, 1, byte(p >> 8), byte(p), 'o', 'k'})
		if e != nil {
			t.Fatal(e)
		}
		buf := make([]byte, 128)
		n, e := u.Read(buf)
		u.Close()
		if e != nil || n < 2 || string(buf[n-2:n]) != "ok" {
			t.Fatalf("relay exchange: %v", e)
		}
	}
	a.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		u, e := net.ListenPacket("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ar.Bind.Port))))
		if e == nil {
			u.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("relay port not released after control close")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
