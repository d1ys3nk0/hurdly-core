// Package flowproof exercises a candidate sing-box per-flow integration seam.
package flowproof

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"syscall"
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
	"github.com/sagernet/sing/service"
	"golang.org/x/net/proxy"
)

type event struct {
	metadata adapter.InboundContext
	exit     string
	closed   bool
	err      error
}
type dispatcher struct {
	outbound.Adapter
	out         adapter.OutboundManager
	connections adapter.ConnectionManager
	events      chan event
}

func (d *dispatcher) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, fmt.Errorf("unexpected dial")
}
func (d *dispatcher) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, fmt.Errorf("unexpected packet")
}
func (d *dispatcher) NewConnection(ctx context.Context, conn net.Conn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	exit := "exit-a"
	if m.User == "bob" {
		exit = "exit-b"
	} else if m.User == "carol" {
		exit = "exit-c"
	}
	d.events <- event{metadata: m, exit: exit}
	target, ok := d.out.Outbound(exit)
	if !ok {
		panic("missing fixture exit")
	}
	d.connections.NewConnection(ctx, target, conn, m, func(err error) {
		d.events <- event{metadata: m, exit: exit, closed: true, err: err}
		if close != nil {
			close(err)
		}
	})
}

func upstream(t *testing.T, label string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT required", 405)
			return
		}
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		scanner := bufio.NewScanner(c)
		for scanner.Scan() {
			fmt.Fprintf(c, "%s:%s\n", label, scanner.Text())
		}
	})}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close(); l.Close() })
	return l.Addr().String()
}
func reserve(t *testing.T) net.Listener {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { l.Close() })
	return l
}
func proxyConn(t *testing.T, addr, user string) net.Conn {
	t.Helper()
	c, e := net.DialTimeout("tcp", addr, 3*time.Second)
	if e != nil {
		t.Fatal(e)
	}
	c.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(c, "CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\nProxy-Authorization: Basic %s\r\n\r\n", base64.StdEncoding.EncodeToString([]byte(user+":pw")))
	resp, e := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: http.MethodConnect})
	if e != nil {
		t.Fatal(e)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("CONNECT: %s", resp.Status)
	}
	return c
}
func exchange(t *testing.T, c net.Conn, want string) {
	t.Helper()
	fmt.Fprint(c, "hello\n")
	line, e := bufio.NewReader(c).ReadString('\n')
	if e != nil {
		t.Fatal(e)
	}
	if line != want+":hello\n" {
		t.Fatalf("got %q", line)
	}
}
func next(t *testing.T, ch <-chan event) event {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(15 * time.Second):
		t.Fatal("event timeout")
		return event{}
	}
}

func TestConcurrentHTTPFlows(t *testing.T) {
	a, b := upstream(t, "a"), upstream(t, "b")
	ah, ap, _ := net.SplitHostPort(a)
	bh, bp, _ := net.SplitHostPort(b)
	httpReservation := reserve(t)
	socksReservation := reserve(t)
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err = syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	bound, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	listen := httpReservation.Addr().(*net.TCPAddr).Port
	socksPort := socksReservation.Addr().(*net.TCPAddr).Port
	missing := bound.(*syscall.SockaddrInet4).Port
	cfg := fmt.Sprintf(`{"log":{"disabled":true},"inbounds":[{"type":"http","tag":"http-in","listen":"127.0.0.1","listen_port":%d,"users":[{"username":"alice","password":"pw"},{"username":"bob","password":"pw"},{"username":"carol","password":"pw"}]},{"type":"socks","tag":"socks-in","listen":"127.0.0.1","listen_port":%d,"users":[{"username":"bob","password":"pw"}]}],"outbounds":[{"type":"proof","tag":"dispatch"},{"type":"http","tag":"exit-a","server":%q,"server_port":%s},{"type":"http","tag":"exit-b","server":%q,"server_port":%s},{"type":"http","tag":"exit-c","server":"127.0.0.1","server_port":%d}]}`, listen, socksPort, ah, ap, bh, bp, missing)
	tunEnabled := os.Getenv("HURDLY_FLOWPROOF_TUN") == "1"
	if tunEnabled {
		if runtime.GOOS != "linux" {
			t.Fatal("TUN fixture requires isolated Linux")
		}
		if _, err := os.Stat("/.dockerenv"); err != nil {
			t.Fatal("TUN fixture requires a disposable Docker container")
		}
		interfaces, err := net.Interfaces()
		if err != nil {
			t.Fatal(err)
		}
		for _, iface := range interfaces {
			if iface.Flags&net.FlagLoopback == 0 {
				t.Fatalf("TUN fixture requires --network none: found %s", iface.Name)
			}
		}
		cfg = strings.Replace(cfg, `],"outbounds":`, `,{"type":"tun","tag":"tun-in","interface_name":"hurdlytest0","address":["172.30.0.1/30"],"auto_route":true,"route_address":["198.18.0.0/15"]}],"outbounds":`, 1)
	}
	events := make(chan event, 16)
	registry := include.OutboundRegistry()
	outbound.Register[struct{}](registry, "proof", func(ctx context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ struct{}) (adapter.Outbound, error) {
		return &dispatcher{Adapter: outbound.NewAdapter("proof", tag, []string{N.NetworkTCP}, nil), out: service.FromContext[adapter.OutboundManager](ctx), connections: service.FromContext[adapter.ConnectionManager](ctx), events: events}, nil
	})
	ctx := box.Context(service.ExtendContext(context.Background()), include.InboundRegistry(), registry, include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	opts, e := json.UnmarshalExtendedContext[option.Options](ctx, []byte(cfg))
	if e != nil {
		t.Fatal(e)
	}
	instance, e := box.New(box.Options{Context: ctx, Options: opts})
	if e != nil {
		t.Fatal(e)
	}
	httpReservation.Close()
	socksReservation.Close()
	if e = instance.Start(); e != nil {
		t.Fatal(e)
	}
	defer instance.Close()
	addr := fmt.Sprintf("127.0.0.1:%d", listen)
	c1 := proxyConn(t, addr, "alice")
	defer c1.Close()
	e1 := next(t, events)
	exchange(t, c1, "a")
	c2 := proxyConn(t, addr, "bob")
	defer c2.Close()
	e2 := next(t, events)
	exchange(t, c2, "b")
	exchange(t, c1, "a")
	for _, x := range []event{e1, e2} {
		if x.metadata.Inbound != "http-in" || x.metadata.Source.Addr.String() != "127.0.0.1" || x.metadata.Destination.String() != "example.test:443" || !strings.HasPrefix(x.exit, "exit-") {
			t.Fatalf("unexpected metadata: %+v", x)
		}
	}
	if e1.metadata.User != "alice" || e2.metadata.User != "bob" || e1.exit != "exit-a" || e2.exit != "exit-b" {
		t.Fatalf("wrong assignments: %+v %+v", e1, e2)
	}
	var tunConn net.Conn
	if tunEnabled {
		var err error
		tunConn, err = net.DialTimeout("tcp", "198.18.0.1:443", 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer tunConn.Close()
		tunConn.SetDeadline(time.Now().Add(10 * time.Second))
		tunEvent := next(t, events)
		if tunEvent.metadata.Inbound != "tun-in" || tunEvent.metadata.Destination.String() != "198.18.0.1:443" || tunEvent.exit != "exit-a" {
			t.Fatalf("TUN metadata: %+v", tunEvent)
		}
		exchange(t, tunConn, "a")
		exchange(t, c2, "b")
		// A synthetic probe connects directly to the loopback upstream, outside
		// the fixture's TUN route, while captured client flows remain active.
		probe := proxyConn(t, a, "probe")
		exchange(t, probe, "a")
		probe.Close()
		select {
		case unexpected := <-events:
			t.Fatalf("probe was routed as a client flow: %+v", unexpected)
		default:
		}
	}
	// A SOCKS flow uses the same per-flow dispatcher while both HTTP streams live.
	dialer, err := proxy.SOCKS5("tcp", fmt.Sprintf("127.0.0.1:%d", socksPort), &proxy.Auth{User: "bob", Password: "pw"}, &net.Dialer{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	socks, err := dialer.Dial("tcp", "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer socks.Close()
	socks.SetDeadline(time.Now().Add(10 * time.Second))
	socksEvent := next(t, events)
	if socksEvent.metadata.Inbound != "socks-in" || socksEvent.metadata.User != "bob" || socksEvent.exit != "exit-b" {
		t.Fatalf("SOCKS metadata: %+v", socksEvent)
	}
	exchange(t, socks, "b")
	exchange(t, c1, "a")
	if tunEnabled {
		exchange(t, tunConn, "a")
	}
	socks.Close()
	if x := next(t, events); !x.closed || x.metadata.Inbound != "socks-in" {
		t.Fatalf("SOCKS close: %+v", x)
	}
	if tunEnabled {
		tunConn.Close()
		if x := next(t, events); !x.closed || x.metadata.Inbound != "tun-in" {
			t.Fatalf("TUN close: %+v", x)
		}
	}
	// A failed upstream dial must still invoke the per-flow completion callback.
	failed, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer failed.Close()
	fmt.Fprintf(failed, "CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\nProxy-Authorization: Basic %s\r\n\r\n", base64.StdEncoding.EncodeToString([]byte("carol:pw")))
	opened := next(t, events)
	closed := next(t, events)
	if opened.metadata.User != "carol" || opened.exit != "exit-c" || opened.closed || !closed.closed || closed.err == nil {
		t.Fatalf("failed dial events: %+v %+v", opened, closed)
	}
	exchange(t, c1, "a")
	c1.Close()
	c2.Close()
	for range 2 {
		if x := next(t, events); !x.closed {
			t.Fatalf("expected close: %+v", x)
		}
	}
}
