package engine_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"golang.org/x/net/proxy"
)

func TestPortableSOCKSUDPDirect(t *testing.T) {
	dest, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	go func() {
		b := make([]byte, 128)
		for {
			n, a, e := dest.ReadFrom(b)
			if e != nil {
				return
			}
			_, _ = dest.WriteTo(b[:n], a)
		}
	}()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Policies: []config.Policy{{Name: "r", DefaultAction: "direct"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	control, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	_ = control.SetDeadline(time.Now().Add(3 * time.Second))
	_, _ = control.Write([]byte{5, 1, 0})
	reply := make([]byte, 2)
	if _, err = io.ReadFull(control, reply); err != nil || reply[1] != 0 {
		t.Fatalf("auth %v %v", reply, err)
	}
	_, _ = control.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	response := make([]byte, 10)
	if _, err = io.ReadFull(control, response); err != nil || response[1] != 0 {
		t.Fatalf("associate %v %v", response, err)
	}
	relay := &net.UDPAddr{IP: net.IP(response[4:8]), Port: int(response[8])<<8 | int(response[9])}
	client, err := net.DialUDP("udp", nil, relay)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	target := dest.LocalAddr().(*net.UDPAddr)
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(target.Port >> 8), byte(target.Port), 'h', 'i'}
	if _, err = client.Write(packet); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 128)
	n, err := client.Read(got)
	if err != nil || n < 2 || string(got[n-2:n]) != "hi" {
		t.Fatalf("reply %v %v", got[:n], err)
	}
	// A later datagram cannot change the destination authorized for this association.
	other, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	otherPort := other.LocalAddr().(*net.UDPAddr).Port
	packet[8], packet[9] = byte(otherPort>>8), byte(otherPort)
	if _, err = client.Write(packet); err != nil {
		t.Fatal(err)
	}
	_ = other.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err = other.ReadFrom(got); err == nil {
		t.Fatal("different destination received a datagram")
	}

}

func TestPortableSOCKSUDPQualifiedProxy(t *testing.T) {
	fixture := startUDPProxyFixture(t)
	path := filepath.Join(t.TempDir(), "nodes.json")
	host, port, _ := net.SplitHostPort(fixture.SOCKSAddress)
	data := fmt.Sprintf(`{"outbounds":[{"type":"socks","server":%q,"server_port":%s}]}`, host, port)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + fixture.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: fixture.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 1000}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
	runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, e := runtime.Snapshot("p")
		if e == nil && len(snap.Active) == 1 && snap.Active[0].UDPAvailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("UDP qualification: %+v %v associations=%d relayed=%d", snap, e, fixture.Associations.Load(), fixture.Relayed.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	baseline := fixture.Relayed.Load()
	control, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	_ = control.SetDeadline(time.Now().Add(3 * time.Second))
	_, _ = control.Write([]byte{5, 1, 0})
	reply := make([]byte, 2)
	if _, err = io.ReadFull(control, reply); err != nil || reply[1] != 0 {
		t.Fatalf("auth %v %v", reply, err)
	}
	_, _ = control.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	response := make([]byte, 10)
	if _, err = io.ReadFull(control, response); err != nil || response[1] != 0 {
		t.Fatalf("associate %v %v", response, err)
	}
	relay := &net.UDPAddr{IP: net.IP(response[4:8]), Port: int(response[8])<<8 | int(response[9])}
	client, err := net.DialUDP("udp", nil, relay)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	_, targetPort, _ := net.SplitHostPort(fixture.EchoAddress)
	nport, _ := strconv.Atoi(targetPort)
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(nport >> 8), byte(nport), 'h', 'i'}
	if _, err = client.Write(packet); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 128)
	n, err := client.Read(got)
	if err != nil || n < 2 || string(got[n-2:n]) != "hi" {
		t.Fatalf("reply %v %v", got[:n], err)
	}
	if fixture.Relayed.Load() <= baseline {
		t.Fatal("UDP reply did not traverse upstream relay")
	}
}

func TestDelayedUDPProbeDoesNotDelayTCPAdmission(t *testing.T) {
	fixture := startUDPProxyFixture(t)
	// The fixture only relays its own echo address; an unresponsive local target
	// is sufficient to show the UDP result does not gate TCP readiness.
	quiet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer quiet.Close()
	path := filepath.Join(t.TempDir(), "nodes")
	if err = os.WriteFile(path, []byte("socks://"+fixture.SOCKSAddress), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + fixture.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: quiet.LocalAddr().String(), Request: "ping", Expected: "pong", TimeoutMS: 3000}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt, err := engine.StartPortableRuntime(ctx, cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(time.Second)
	for {
		snap, e := rt.Snapshot("p")
		if e == nil && len(snap.Active) == 1 {
			if snap.Active[0].UDPAvailable {
				t.Fatal("unverified UDP admitted")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("TCP admission delayed: %+v %v", snap, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	dialer, err := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	c, err := dialer.Dial("tcp", fixture.EchoAddress)
	if err != nil {
		t.Fatalf("TCP proxy unavailable while UDP pending: %v", err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	_, err = io.WriteString(c, "GET / HTTP/1.0\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "ok" {
		t.Fatalf("TCP response %q: %v", body, err)
	}
	deadline = time.Now().Add(time.Second)
	for fixture.Associations.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("initial UDP probe did not start")
		}
		time.Sleep(time.Millisecond)
	}
	before := fixture.Associations.Load()
	start := time.Now()
	if err := rt.Resurvey(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("resurvey waited for delayed UDP")
	}
	deadline = time.Now().Add(time.Second)
	for fixture.Associations.Load() <= before {
		if time.Now().After(deadline) {
			t.Fatal("resurvey UDP probe did not survive operation return")
		}
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { _ = rt.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runtime did not cancel and join UDP probes")
	}
}

func TestPoolCloseUDPCancelsAndJoinsPendingProbe(t *testing.T) {
	fixture := startUDPProxyFixture(t)
	quiet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer quiet.Close()
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "s", Data: []byte("socks://" + fixture.SOCKSAddress)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := candidateroute.New(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer batch.Close()
	p := new(pool.Pool)
	cfg := pool.Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Minute, Profile: health.Profile{Name: "h", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://" + fixture.EchoAddress, Status: 200, Bytes: 2, Timeout: time.Second}}}, UDP: &health.UDPProbe{Address: quiet.LocalAddr().String(), Request: "ping", Expected: "pong", Timeout: 30 * time.Second}}}
	if err = p.SurveyWithUDPContext(context.Background(), context.Background(), cfg, batch.Candidates()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for fixture.Associations.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("UDP probe did not start")
		}
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { p.CloseUDP(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("CloseUDP did not cancel and join probe")
	}
	p.CloseUDP()
	if got := p.Snapshot(); len(got.Active) != 1 || got.Active[0].UDPAvailable {
		t.Fatalf("unexpected admission after cancellation: %+v", got)
	}
}

func TestPortableSOCKSUDPConfiguredRelay(t *testing.T) {
	dest, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	go func() {
		b := make([]byte, 128)
		n, a, e := dest.ReadFrom(b)
		if e == nil {
			_, _ = dest.WriteTo(b[:n], a)
		}
	}()
	reserved, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := reserved.LocalAddr().(*net.UDPAddr).Port
	reserved.Close()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Policies: []config.Policy{{Name: "r", DefaultAction: "direct"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, UDPRelay: &config.UDPRelay{PortStart: port, PortEnd: port, AdvertiseAddress: "127.0.0.1"}, AllowedSources: []string{"127.0.0.0/8"}}}}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = c.Write([]byte{5, 1, 0})
	auth := make([]byte, 2)
	if _, err = io.ReadFull(c, auth); err != nil || auth[1] != 0 {
		t.Fatalf("auth %v %v", auth, err)
	}
	_, _ = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	reply := make([]byte, 10)
	if _, err = io.ReadFull(c, reply); err != nil || reply[1] != 0 {
		t.Fatalf("associate %v %v", reply, err)
	}
	if !net.IP(reply[4:8]).Equal(net.IPv4(127, 0, 0, 1)) || int(reply[8])<<8|int(reply[9]) != port {
		t.Fatalf("advertised relay %v", reply)
	}
	udp, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IP(reply[4:8]), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	_ = udp.SetDeadline(time.Now().Add(time.Second))
	target := dest.LocalAddr().(*net.UDPAddr)
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(target.Port >> 8), byte(target.Port), 'o', 'k'}
	if _, err = udp.Write(packet); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 128)
	n, err := udp.Read(b)
	if err != nil || n < 2 || string(b[n-2:n]) != "ok" {
		t.Fatalf("relay reply %v %v", b[:n], err)
	}
}

func TestUDPStrategiesExcludeTCPOnlyCandidate(t *testing.T) {
	for _, mode := range []string{"failover", "fastest", "round-robin", "least-connections", "weighted", "sticky", "manual"} {
		t.Run(mode, func(t *testing.T) {
			fixture := startUDPProxyFixture(t)
			tcpOnly := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "CONNECT" || r.Host != fixture.EchoAddress {
					http.Error(w, "denied", 403)
					return
				}
				upstream, err := net.DialTimeout("tcp", fixture.EchoAddress, time.Second)
				if err != nil {
					return
				}
				defer upstream.Close()
				client, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					return
				}
				defer client.Close()
				_, _ = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
				go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
				_, _ = io.Copy(client, upstream)
			}))
			defer tcpOnly.Close()
			socksSource := "socks://" + fixture.SOCKSAddress
			inputs := []source.Input{{Name: "udp", Data: []byte(socksSource)}, {Name: "tcp", Data: []byte(tcpOnly.URL)}}
			nodes, err := source.Import(context.Background(), inputs, source.Options{})
			if err != nil || len(nodes) != 2 {
				t.Fatalf("nodes %v %v", nodes, err)
			}
			udpID, tcpID := nodes[0].ID, nodes[1].ID
			path := filepath.Join(t.TempDir(), "nodes")
			if err = os.WriteFile(path, []byte(socksSource+"\n"+tcpOnly.URL), 0600); err != nil {
				t.Fatal(err)
			}
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := l.Addr().String()
			l.Close()
			cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + fixture.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: fixture.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 250}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: mode}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, UDPTimeoutSeconds: 1, AllowedSources: []string{"127.0.0.0/8"}}}}
			events := make(chan string, 20)
			rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			deadline := time.Now().Add(5 * time.Second)
			for {
				snap, e := rt.Snapshot("p")
				ready := false
				for _, m := range snap.Active {
					if m.ID == udpID && m.UDPAvailable {
						ready = true
					}
					if m.ID == tcpID && m.UDPAvailable {
						t.Fatal("TCP-only node qualified for UDP")
					}
				}
				if e == nil && len(snap.Active) == 2 && ready {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("qualification %+v %v", snap, e)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if mode == "manual" {
				if err = rt.Pin(context.Background(), "p", tcpID); err != nil {
					t.Fatal(err)
				}
				dialer, e := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
				if e != nil {
					t.Fatal(e)
				}
				tcp, e := dialer.Dial("tcp", fixture.EchoAddress)
				if e != nil {
					t.Fatalf("TCP-only candidate unavailable: %v", e)
				}
				_ = tcp.SetDeadline(time.Now().Add(time.Second))
				_, e = io.WriteString(tcp, "GET / HTTP/1.0\r\n\r\n")
				if e != nil {
					t.Fatal(e)
				}
				response, e := http.ReadResponse(bufio.NewReader(tcp), nil)
				if e != nil {
					t.Fatal(e)
				}
				_, _ = io.Copy(io.Discard, response.Body)
				response.Body.Close()
				tcp.Close()
				select {
				case id := <-events:
					if id != tcpID {
						t.Fatal("wrong TCP candidate")
					}
				case <-time.After(time.Second):
					t.Fatal("TCP selection missing")
				}
				if err = exchangeUDPAssociation(addr, fixture.EchoAddress); err == nil {
					t.Fatal("manual TCP-only pin sent UDP")
				}
				if err = rt.Pin(context.Background(), "p", udpID); err != nil {
					t.Fatal(err)
				}
			}

			first, e := openUDPAssociation(addr)
			if e != nil {
				t.Fatal(e)
			}
			defer first.Close()
			second, e := openUDPAssociation(addr)
			if e != nil {
				t.Fatal(e)
			}
			defer second.Close()
			results := make(chan error, 2)
			start := make(chan struct{})
			for _, association := range []*heldUDPAssociation{first, second} {
				go func(a *heldUDPAssociation) { <-start; results <- a.exchange(fixture.EchoAddress) }(association)
			}
			close(start)
			for i := 0; i < 2; i++ {
				if e := <-results; e != nil {
					t.Fatal(e)
				}
			}
			for i := 0; i < 2; i++ {
				select {
				case id := <-events:
					if id != udpID {
						t.Fatalf("selected TCP-only member %s", id)
					}
				case <-time.After(time.Second):
					t.Fatal("selection not observed")
				}
			}
			// The live control sockets are deliberately retained while idle expiry frees both relay ports.
			ports := []int{first.udp.RemoteAddr().(*net.UDPAddr).Port, second.udp.RemoteAddr().(*net.UDPAddr).Port}
			for _, port := range ports {
				until := time.Now().Add(3 * time.Second)
				for {
					probe, e := net.ListenPacket("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
					if e == nil {
						probe.Close()
						break
					}
					if time.Now().After(until) {
						t.Fatalf("%s idle relay %d not released", mode, port)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			if e := exchangeUDPAssociation(addr, fixture.EchoAddress); e != nil {
				t.Fatalf("%s cannot reacquire after idle: %v", mode, e)
			}
			select {
			case id := <-events:
				if id != udpID {
					t.Fatalf("wrong exit after idle: %s", id)
				}
			case <-time.After(time.Second):
				t.Fatal("selection after idle missing")
			}

		})
	}
}

func exchangeUDPAssociation(addr, target string) error {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if _, err = c.Write([]byte{5, 1, 0}); err != nil {
		return err
	}
	auth := make([]byte, 2)
	if _, err = io.ReadFull(c, auth); err != nil {
		return err
	}
	if auth[1] != 0 {
		return fmt.Errorf("authentication rejected")
	}
	if _, err = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		return err
	}
	reply := make([]byte, 10)
	if _, err = io.ReadFull(c, reply); err != nil {
		return err
	}
	if reply[1] != 0 {
		return fmt.Errorf("associate rejected")
	}
	udp, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IP(reply[4:8]), Port: int(reply[8])<<8 | int(reply[9])})
	if err != nil {
		return err
	}
	defer udp.Close()
	_ = udp.SetDeadline(time.Now().Add(400 * time.Millisecond))
	_, port, _ := net.SplitHostPort(target)
	nport, _ := strconv.Atoi(port)
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(nport >> 8), byte(nport), 'o', 'k'}
	if _, err = udp.Write(packet); err != nil {
		return err
	}
	b := make([]byte, 128)
	n, err := udp.Read(b)
	if err != nil {
		return err
	}
	if n < 2 || string(b[n-2:n]) != "ok" {
		return fmt.Errorf("unexpected UDP reply")
	}
	return nil
}

func TestStrictStickyUDPDoesNotEscapeTCPOnlyAssignment(t *testing.T) {
	fixture := startUDPProxyFixture(t)
	socks := "socks://" + fixture.SOCKSAddress
	parsed, err := source.Import(context.Background(), []source.Input{{Name: "u", Data: []byte(socks)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	udpID := parsed[0].ID
	var tcpOnly *httptest.Server
	var tcpID string
	for i := 0; i < 64; i++ {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "CONNECT" || r.Host != fixture.EchoAddress {
				http.Error(w, "denied", 403)
				return
			}
			upstream, e := net.DialTimeout("tcp", fixture.EchoAddress, time.Second)
			if e != nil {
				return
			}
			defer upstream.Close()
			client, _, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer client.Close()
			_, _ = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
			go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
			_, _ = io.Copy(client, upstream)
		}))
		nodes, e := source.Import(context.Background(), []source.Input{{Name: "t", Data: []byte(server.URL)}}, source.Options{})
		if e != nil {
			server.Close()
			t.Fatal(e)
		}
		if nodes[0].ID < udpID {
			tcpOnly = server
			tcpID = nodes[0].ID
			break
		}
		server.Close()
	}
	if tcpOnly == nil {
		t.Skip("could not create lower-sorted TCP candidate")
	}
	defer tcpOnly.Close()
	path := filepath.Join(t.TempDir(), "nodes")
	if err = os.WriteFile(path, []byte(socks+"\n"+tcpOnly.URL), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + fixture.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: fixture.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 250}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "sticky", StickyStrict: true}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 10)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, e := rt.Snapshot("p")
		ready := false
		for _, m := range snap.Active {
			if m.ID == udpID && m.UDPAvailable {
				ready = true
			}
		}
		if e == nil && len(snap.Active) == 2 && ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("qualification %+v %v", snap, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	dialer, err := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	c, err := dialer.Dial("tcp", fixture.EchoAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case id := <-events:
		if id != tcpID {
			t.Fatalf("TCP assigned %s, expected %s", id, tcpID)
		}
	case <-time.After(time.Second):
		t.Fatal("missing TCP selection")
	}
	if err = exchangeUDPAssociation(addr, fixture.EchoAddress); err == nil {
		t.Fatal("strict affinity reassigned TCP-only key to UDP exit")
	}
}

func TestSOCKSUDPRelayReleasesPortOnIdleAndControlClose(t *testing.T) {
	for _, reason := range []string{"idle", "control"} {
		t.Run(reason, func(t *testing.T) {
			dest, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer dest.Close()
			go func() {
				b := make([]byte, 128)
				n, a, e := dest.ReadFrom(b)
				if e == nil {
					_, _ = dest.WriteTo(b[:n], a)
				}
			}()
			reserved, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			port := reserved.LocalAddr().(*net.UDPAddr).Port
			reserved.Close()
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := l.Addr().String()
			l.Close()
			cfg := &config.Config{Policies: []config.Policy{{Name: "r", DefaultAction: "direct"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, UDPTimeoutSeconds: 1, UDPRelay: &config.UDPRelay{PortStart: port, PortEnd: port, AdvertiseAddress: "127.0.0.1"}, AllowedSources: []string{"127.0.0.0/8"}}}}
			instance, err := engine.StartPortable(context.Background(), cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer instance.Close()
			control, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			_ = control.SetDeadline(time.Now().Add(4 * time.Second))
			_, _ = control.Write([]byte{5, 1, 0})
			auth := make([]byte, 2)
			if _, err = io.ReadFull(control, auth); err != nil || auth[1] != 0 {
				t.Fatalf("auth %v %v", auth, err)
			}
			_, _ = control.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
			reply := make([]byte, 10)
			if _, err = io.ReadFull(control, reply); err != nil || reply[1] != 0 {
				t.Fatalf("associate %v %v", reply, err)
			}
			udp, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
			if err != nil {
				t.Fatal(err)
			}
			defer udp.Close()
			_ = udp.SetDeadline(time.Now().Add(time.Second))
			target := dest.LocalAddr().(*net.UDPAddr)
			packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(target.Port >> 8), byte(target.Port), 'o', 'k'}
			if _, err = udp.Write(packet); err != nil {
				t.Fatal(err)
			}
			b := make([]byte, 128)
			if _, err = udp.Read(b); err != nil {
				t.Fatal(err)
			}
			if reason == "control" {
				control.Close()
			}
			deadline := time.Now().Add(3 * time.Second)
			for {
				probe, e := net.ListenPacket("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
				if e == nil {
					probe.Close()
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("relay port not released after %s: %v", reason, e)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

func TestUDPLeastConnectionsKeepsSessionsAndReleasesLoads(t *testing.T) {
	a := startUDPProxyFixture(t)
	b := startAdditionalUDPProxy(t, a.EchoAddress)
	inputs := []source.Input{{Name: "a", Data: []byte("socks://" + a.SOCKSAddress)}, {Name: "b", Data: []byte("socks://" + b.SOCKSAddress)}}
	nodes, err := source.Import(context.Background(), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "nodes")
	if err = os.WriteFile(path, []byte("socks://"+a.SOCKSAddress+"\nsocks://"+b.SOCKSAddress), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + a.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: a.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 1000}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "least-connections"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, UDPTimeoutSeconds: 1, AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 20)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, e := rt.Snapshot("p")
		ready := 0
		for _, m := range snap.Active {
			if m.UDPAvailable {
				ready++
			}
		}
		if e == nil && ready == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("qualification %+v %v", snap, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	first, err := openUDPAssociation(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err = first.exchange(a.EchoAddress); err != nil {
		t.Fatal(err)
	}
	id1 := <-events
	second, err := openUDPAssociation(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err = second.exchange(a.EchoAddress); err != nil {
		t.Fatal(err)
	}
	id2 := <-events
	if id1 == id2 || (id1 != nodes[0].ID && id1 != nodes[1].ID) || (id2 != nodes[0].ID && id2 != nodes[1].ID) {
		t.Fatalf("two concurrent exits: %q %q", id1, id2)
	}
	other, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	otherPort := other.LocalAddr().(*net.UDPAddr).Port
	changed := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(otherPort >> 8), byte(otherPort), 'x'}
	if _, err = first.udp.Write(changed); err != nil {
		t.Fatal(err)
	}
	_ = other.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err = other.ReadFrom(make([]byte, 16)); err == nil {
		t.Fatal("association escaped first destination")
	}
	beforeA, beforeB := a.Relayed.Load(), b.Relayed.Load()
	if err = first.exchange(a.EchoAddress); err != nil {
		t.Fatal(err)
	}
	if id1 == nodes[0].ID && (a.Relayed.Load() <= beforeA || b.Relayed.Load() != beforeB) {
		t.Fatal("first session changed exit")
	}
	if id1 == nodes[1].ID && (b.Relayed.Load() <= beforeB || a.Relayed.Load() != beforeA) {
		t.Fatal("first session changed exit")
	}
	first.Close()
	// Keep the second lease active while waiting for the first control close to release its load.
	deadline = time.Now().Add(time.Second)
	var third *heldUDPAssociation
	for {
		candidate, e := openUDPAssociation(addr)
		if e != nil {
			t.Fatal(e)
		}
		if e = candidate.exchange(a.EchoAddress); e != nil {
			candidate.Close()
			t.Fatal(e)
		}
		id3 := <-events
		if id3 == id1 {
			third = candidate
			break
		}
		candidate.Close()
		if time.Now().After(deadline) {
			t.Fatalf("closed association load not released; selected %s", id3)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer third.Close()
	// Keep the second session busy while the third is allowed to expire.
	idlePort := third.udp.RemoteAddr().(*net.UDPAddr).Port
	deadline = time.Now().Add(3 * time.Second)
	for {
		if err = second.exchange(a.EchoAddress); err != nil {
			t.Fatalf("healthy session interrupted: %v", err)
		}
		probe, e := net.ListenPacket("udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(idlePort)))
		if e == nil {
			probe.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("idle association did not expire")
		}
		time.Sleep(100 * time.Millisecond)
	}
	fourth, e := openUDPAssociation(addr)
	if e != nil {
		t.Fatal(e)
	}
	defer fourth.Close()
	if e = fourth.exchange(a.EchoAddress); e != nil {
		t.Fatal(e)
	}
	if id4 := <-events; id4 != id1 {
		t.Fatalf("idle load not released: %s", id4)
	}
}

type heldUDPAssociation struct {
	control net.Conn
	udp     *net.UDPConn
}

func openUDPAssociation(addr string) (*heldUDPAssociation, error) {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = c.Write([]byte{5, 1, 0}); err != nil {
		c.Close()
		return nil, err
	}
	auth := make([]byte, 2)
	if _, err = io.ReadFull(c, auth); err != nil || auth[1] != 0 {
		c.Close()
		return nil, fmt.Errorf("auth: %v", err)
	}
	if _, err = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		c.Close()
		return nil, err
	}
	reply := make([]byte, 10)
	if _, err = io.ReadFull(c, reply); err != nil || reply[1] != 0 {
		c.Close()
		return nil, fmt.Errorf("associate: %v", err)
	}
	udp, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IP(reply[4:8]), Port: int(reply[8])<<8 | int(reply[9])})
	if err != nil {
		c.Close()
		return nil, err
	}
	return &heldUDPAssociation{control: c, udp: udp}, nil
}
func (a *heldUDPAssociation) Close() { _ = a.control.Close(); _ = a.udp.Close() }
func (a *heldUDPAssociation) exchange(target string) error {
	_, port, _ := net.SplitHostPort(target)
	nport, _ := strconv.Atoi(port)
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(nport >> 8), byte(nport), 'o', 'k'}
	_ = a.udp.SetDeadline(time.Now().Add(time.Second))
	if _, err := a.udp.Write(packet); err != nil {
		return err
	}
	b := make([]byte, 128)
	n, err := a.udp.Read(b)
	if err != nil {
		return err
	}
	if n < 2 || string(b[n-2:n]) != "ok" {
		return fmt.Errorf("unexpected UDP reply")
	}
	return nil
}

func TestUDPFailedHandoffReleasesLoadAndRecoveryUsesHealthyExit(t *testing.T) {
	a := startUDPProxyFixture(t)
	b := startAdditionalUDPProxy(t, a.EchoAddress)
	inputs := []source.Input{{Name: "a", Data: []byte("socks://" + a.SOCKSAddress)}, {Name: "b", Data: []byte("socks://" + b.SOCKSAddress)}}
	nodes, err := source.Import(context.Background(), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "nodes")
	if err = os.WriteFile(path, []byte("socks://"+a.SOCKSAddress+"\nsocks://"+b.SOCKSAddress), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + a.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: a.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 250}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "least-connections"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, UDPTimeoutSeconds: 1, AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 20)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, e := rt.Snapshot("p")
		ready := 0
		for _, m := range snap.Active {
			if m.UDPAvailable {
				ready++
			}
		}
		if e == nil && ready == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("qualification %+v %v", snap, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	deadID, healthyID := nodes[0].ID, nodes[1].ID
	healthy := b
	if deadID < healthyID {
		a.stop()
	} else {
		deadID, healthyID = healthyID, deadID
		healthy = a
		b.stop()
	}
	healthyBefore := healthy.Relayed.Load()
	// The first stale selection fails; it must not be replayed on the other exit.
	if err = exchangeUDPAssociation(addr, a.EchoAddress); err == nil {
		t.Fatal("failed exit unexpectedly replied")
	}
	select {
	case id := <-events:
		if id != deadID {
			t.Fatalf("first selected %s", id)
		}
	case <-time.After(time.Second):
		t.Fatal("missing failed selection")
	}
	// A second independent attempt chooses the same lowest-load dead exit, proving
	// the failed handoff did not leave its load behind or replay to the healthy exit.
	if err = exchangeUDPAssociation(addr, a.EchoAddress); err == nil {
		t.Fatal("failed exit unexpectedly replied")
	}
	select {
	case id := <-events:
		if id != deadID {
			t.Fatalf("failed handoff retained load: %s", id)
		}
	case <-time.After(time.Second):
		t.Fatal("missing second selection")
	}
	if got := healthy.Relayed.Load(); got != healthyBefore {
		t.Fatalf("failed payload was replayed on healthy exit: before=%d after=%d", healthyBefore, got)
	}
	if err = rt.Resurvey(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		snap, e := rt.Snapshot("p")
		if e == nil && len(snap.Active) == 1 && snap.Active[0].ID == healthyID && snap.Active[0].UDPAvailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("recovery %+v %v", snap, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = exchangeUDPAssociation(addr, a.EchoAddress); err != nil {
		t.Fatalf("healthy exit unavailable: %v", err)
	}
	select {
	case id := <-events:
		if id != healthyID {
			t.Fatalf("recovery selected %s", id)
		}
	case <-time.After(time.Second):
		t.Fatal("missing recovered selection")
	}
}
