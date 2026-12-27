//go:build linux

package engine_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"golang.org/x/net/proxy"
)

// Run only in the network-none container documented in fallback-verification.md.
func TestFallbackCapture(t *testing.T) {
	if os.Getenv("HURDLY_CAPTURE_ISOLATED") != "1" {
		t.Skip("isolated capture container only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	if len(interfaces) != 1 || interfaces[0].Name != "lo" {
		t.Fatalf("network not isolated: %+v", interfaces)
	}
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, 0x0300)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: 0x0300, Ifindex: interfaces[0].Index}); err != nil {
		t.Fatal(err)
	}
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 100000}); err != nil {
		t.Fatal(err)
	}
	packets := make(chan []byte, 4096)
	var dropped atomic.Uint64
	done := make(chan struct{})
	go func() {
		b := make([]byte, 65536)
		for {
			n, _, e := syscall.Recvfrom(fd, b, 0)
			if e != nil {
				select {
				case <-done:
					return
				default:
					continue
				}
			}
			p := append([]byte(nil), b[:n]...)
			select {
			case packets <- p:
			default:
				dropped.Add(1)
			}
		}
	}()
	defer close(done)
	for _, family := range []struct{ name, ip string }{{"ipv4", "127.0.0.1"}, {"ipv6", "::1"}} {
		for _, transport := range []string{"tcp", "udp"} {
			for _, action := range []string{"direct", "block", "proxy", "fallback"} {
				t.Run(family.name+"/"+transport+"/"+action, func(t *testing.T) {
					network := transport + "4"
					if family.name == "ipv6" {
						network = transport + "6"
					}
					var port int
					if transport == "tcp" {
						l, e := net.Listen(network, net.JoinHostPort(family.ip, "0"))
						if e != nil {
							t.Fatal(e)
						}
						defer l.Close()
						port = l.Addr().(*net.TCPAddr).Port
						go func() {
							for {
								c, e := l.Accept()
								if e != nil {
									return
								}
								go func() { defer c.Close(); _, _ = io.Copy(io.Discard, c) }()
							}
						}()
					} else {
						l, e := net.ListenPacket(network, net.JoinHostPort(family.ip, "0"))
						if e != nil {
							t.Fatal(e)
						}
						defer l.Close()
						port = l.LocalAddr().(*net.UDPAddr).Port
						go func() {
							b := make([]byte, 1024)
							for {
								if _, _, e := l.ReadFrom(b); e != nil {
									return
								}
							}
						}()
					}
					probe, e := net.Listen("tcp4", "127.0.0.1:0")
					if e != nil {
						t.Fatal(e)
					}
					addr := probe.Addr().String()
					probe.Close()
					policy := config.Policy{Name: "p", DefaultAction: action}
					if action == "fallback" {
						policy.DefaultAction, policy.Fallback = "proxy", "direct"
					}
					cfg := &config.Config{Policies: []config.Policy{policy}, Listeners: []config.Listener{{Name: "s", Type: "socks5", Listen: addr, Pool: "missing", Policy: "p", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
					box, e := engine.StartPortable(context.Background(), cfg, nil)
					if e != nil {
						t.Fatal(e)
					}
					defer box.Close()
					marker := []byte(fmt.Sprintf("hurdly-capture-%s-%s-%s", family.name, transport, action))
					target := net.JoinHostPort(family.ip, fmt.Sprint(port))
					if transport == "tcp" {
						d, e := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
						if e != nil {
							t.Fatal(e)
						}
						c, e := d.Dial("tcp", target)
						if e == nil {
							_, _ = c.Write(marker)
							c.Close()
						} else if action == "direct" || action == "fallback" {
							t.Fatalf("direct dial: %v", e)
						}
					} else {
						c, e := net.DialTimeout("tcp", addr, time.Second)
						if e != nil {
							t.Fatal(e)
						}
						defer c.Close()
						_ = c.SetDeadline(time.Now().Add(2 * time.Second))
						_, _ = c.Write([]byte{5, 1, 0})
						reply := make([]byte, 2)
						if _, e = io.ReadFull(c, reply); e != nil || reply[1] != 0 {
							t.Fatalf("auth %v %v", reply, e)
						}
						_, _ = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
						response := make([]byte, 10)
						if _, e = io.ReadFull(c, response); e != nil || response[1] != 0 {
							t.Fatalf("associate %v %v", response, e)
						}
						relay := &net.UDPAddr{IP: net.IP(response[4:8]), Port: int(binary.BigEndian.Uint16(response[8:10]))}
						u, e := net.DialUDP("udp4", nil, relay)
						if e != nil {
							t.Fatal(e)
						}
						defer u.Close()
						ip := net.ParseIP(family.ip)
						pkt := []byte{0, 0, 0}
						if family.name == "ipv4" {
							pkt = append(pkt, 1)
							pkt = append(pkt, ip.To4()...)
						} else {
							pkt = append(pkt, 4)
							pkt = append(pkt, ip.To16()...)
						}
						pkt = append(pkt, byte(port>>8), byte(port))
						pkt = append(pkt, marker...)
						if _, e = u.Write(pkt); e != nil {
							t.Fatal(e)
						}
					}
					deadline := time.After(500 * time.Millisecond)
					found := false
				loop:
					for {
						select {
						case p := <-packets:
							if captureDestination(p, family.name, transport, port, marker) {
								found = true
								break loop
							}
						case <-deadline:
							break loop
						}
					}
					if dropped.Load() != 0 {
						t.Fatal("capture queue overflow")
					}
					if found != (action == "direct" || action == "fallback") {
						t.Fatalf("captured destination payload=%v for %s", found, action)
					}
					t.Logf("destination payload captured: %v", found)
				})
			}
		}
	}
	t.Run("qualification-exhaustion-recovery-ipv4-tcp", func(t *testing.T) {
		var unhealthy atomic.Bool
		unhealthy.Store(true)
		arrived := make(chan string, 4)
		handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			_, _ = fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			line, e := b.ReadString('\n')
			if e != nil {
				return
			}
			if strings.HasPrefix(line, "GET ") {
				for {
					h, e := b.ReadString('\n')
					if e != nil || h == "\r\n" {
						break
					}
				}
				status := "200 OK"
				if unhealthy.Load() {
					status = "503 Unavailable"
				}
				_, _ = fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx", status)
				return
			}
			arrived <- line
		})
		upstream := httptest.NewServer(handler)
		defer upstream.Close()
		dir := t.TempDir()
		if e := os.Chmod(dir, 0700); e != nil {
			t.Fatal(e)
		}
		path := filepath.Join(dir, "source")
		if e := os.WriteFile(path, []byte(upstream.URL), 0600); e != nil {
			t.Fatal(e)
		}
		dest, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer dest.Close()
		port := dest.Addr().(*net.TCPAddr).Port
		probe, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		addr := probe.Addr().String()
		probe.Close()
		cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "socks", Type: "socks5", Listen: addr, Pool: "p", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
		router, e := routing.NewDispatcher(cfg, filepath.Join(dir, "rules"))
		if e != nil {
			t.Fatal(e)
		}
		rt, e := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{Decider: router})
		if e != nil {
			t.Fatal(e)
		}
		defer rt.Close()
		wait := func(want int) {
			t.Helper()
			until := time.Now().Add(5 * time.Second)
			for {
				s, e := rt.Snapshot("p")
				if e == nil && s.Complete && len(s.Active) == want {
					return
				}
				if time.Now().After(until) {
					t.Fatalf("pool did not reach %d active: %+v %v", want, s, e)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		wait(0)
		dial := func(marker string) error {
			d, e := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
			if e != nil {
				return e
			}
			c, e := d.Dial("tcp", dest.Addr().String())
			if e != nil {
				return e
			}
			defer c.Close()
			_, e = io.WriteString(c, marker+"\n")
			return e
		}
		checkNoDirect := func(marker string) {
			t.Helper()
			timer := time.NewTimer(500 * time.Millisecond)
			defer timer.Stop()
			for {
				select {
				case p := <-packets:
					if captureDestination(p, "ipv4", "tcp", port, []byte(marker)) {
						t.Fatalf("direct payload observed: %s", marker)
					}
				case <-timer.C:
					if dropped.Load() != 0 {
						t.Fatal("capture queue overflow")
					}
					return
				}
			}
		}
		_ = dial("failed-qualification-marker")
		checkNoDirect("failed-qualification-marker")
		unhealthy.Store(false)
		if e = rt.Resurvey(context.Background(), "p"); e != nil {
			t.Fatal(e)
		}
		wait(1)
		if e = dial("recovered-proxy-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "recovered-proxy-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("recovered proxy did not receive marker")
		}
		checkNoDirect("recovered-proxy-marker")
		unhealthy.Store(true)
		if e = rt.Resurvey(context.Background(), "p"); e != nil {
			t.Fatal(e)
		}
		wait(0)
		_ = dial("exhaustion-marker")
		checkNoDirect("exhaustion-marker")
		unhealthy.Store(false)
		if e = rt.Resurvey(context.Background(), "p"); e != nil {
			t.Fatal(e)
		}
		wait(1)
		if e = dial("second-recovery-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "second-recovery-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("second recovery did not reach proxy")
		}
		checkNoDirect("second-recovery-marker")
		next := *cfg
		next.Policies = []config.Policy{{Name: "p", Rules: []config.Rule{{IP: "127.0.0.1", Action: "proxy"}}}}
		if e = router.Reload(&next); e != nil {
			t.Fatal(e)
		}
		if e = dial("reload-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "reload-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("reload lost proxy")
		}
		checkNoDirect("reload-marker")
		bad := next
		bad.Policies = []config.Policy{{Name: "p", Rules: []config.Rule{{CIDR: "invalid", Action: "proxy"}}}}
		if e = router.Reload(&bad); e == nil {
			t.Fatal("invalid reload accepted")
		}
		if e = dial("invalid-reload-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "invalid-reload-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("invalid reload lost proxy")
		}
		checkNoDirect("invalid-reload-marker")

		fallbackPolicy := *cfg
		fallbackPolicy.Policies = []config.Policy{{Name: "p", Fallback: "direct"}}
		if e = rt.ReloadPolicy(func(before func()) error { return router.ReloadBeforePublish(&fallbackPolicy, before) }); e != nil {
			t.Fatal(e)
		}
		unhealthy.Store(true)
		if e = rt.Resurvey(context.Background(), "p"); e != nil {
			t.Fatal(e)
		}
		wait(0)
		if e = dial("fallback-before-recovery"); e != nil {
			t.Fatal(e)
		}
		timer := time.NewTimer(time.Second)
		foundFallback := false
	fallbackCapture:
		for {
			select {
			case p := <-packets:
				if captureDestination(p, "ipv4", "tcp", port, []byte("fallback-before-recovery")) {
					foundFallback = true
					break fallbackCapture
				}
			case <-timer.C:
				break fallbackCapture
			}
		}
		timer.Stop()
		if !foundFallback || dropped.Load() != 0 {
			t.Fatal("fallback marker not captured")
		}
		select {
		case got := <-arrived:
			t.Fatalf("fallback also reached proxy: %q", got)
		default:
		}
		unhealthy.Store(false)
		if e = rt.Resurvey(context.Background(), "p"); e != nil {
			t.Fatal(e)
		}
		wait(1)
		if e = dial("proxy-after-fallback"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "proxy-after-fallback\n" {
				t.Fatalf("proxy got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("recovered proxy did not receive marker")
		}
		checkNoDirect("proxy-after-fallback")
		select {
		case got := <-arrived:
			t.Fatalf("duplicate proxy payload: %q", got)
		default:
		}

		if e = rt.Close(); e != nil {
			t.Fatal(e)
		}
		t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
		manual := *cfg
		manual.Pools = []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "manual"}}
		rt, e = engine.StartPortableRuntime(context.Background(), &manual, engine.PortableOptions{Decider: router})
		if e != nil {
			t.Fatal(e)
		}
		defer rt.Close()
		wait(1)
		snap, e := rt.Snapshot("p")
		if e != nil {
			t.Fatal(e)
		}
		pin := snap.Active[0].ID
		if e = rt.Pin(context.Background(), "p", pin); e != nil {
			t.Fatal(e)
		}
		if e = dial("manual-pin-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "manual-pin-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("manual pin did not reach proxy")
		}
		checkNoDirect("manual-pin-marker")
		replacement := httptest.NewServer(handler)
		defer replacement.Close()
		if e = os.WriteFile(path, []byte(replacement.URL), 0600); e != nil {
			t.Fatal(e)
		}
		if e = rt.RefreshSources(context.Background()); e != nil {
			t.Fatal(e)
		}
		snap, e = rt.Snapshot("p")
		if e != nil || len(snap.Active) != 1 || snap.Active[0].ID == pin || rt.ManualPin("p") != pin {
			t.Fatalf("missing pin state: %+v %v", snap, e)
		}
		_ = dial("missing-pin-marker")
		checkNoDirect("missing-pin-marker")
		select {
		case got := <-arrived:
			t.Fatalf("missing pin reached upstream: %q", got)
		default:
		}
		if e = os.WriteFile(path, []byte(upstream.URL), 0600); e != nil {
			t.Fatal(e)
		}
		if e = rt.RefreshSources(context.Background()); e != nil {
			t.Fatal(e)
		}
		if e = dial("pin-restored-marker"); e != nil {
			t.Fatal(e)
		}
		select {
		case got := <-arrived:
			if got != "pin-restored-marker\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("restored pin did not reach proxy")
		}
		checkNoDirect("pin-restored-marker")

	})

	t.Run("udp-policy-reload-ipv4", func(t *testing.T) {
		fixture := startUDPProxyFixture(t)
		path := filepath.Join(t.TempDir(), "nodes.json")
		host, portString, e := net.SplitHostPort(fixture.SOCKSAddress)
		if e != nil {
			t.Fatal(e)
		}
		data := fmt.Sprintf(`{"outbounds":[{"type":"socks","server":%q,"server_port":%s}]}`, host, portString)
		if e = os.WriteFile(path, []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		addr := l.Addr().String()
		l.Close()
		cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + fixture.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: fixture.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 1000}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "p", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
		router, e := routing.NewDispatcher(cfg, filepath.Join(t.TempDir(), "rules"))
		if e != nil {
			t.Fatal(e)
		}
		rt, e := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{Decider: router})
		if e != nil {
			t.Fatal(e)
		}
		defer rt.Close()
		until := time.Now().Add(5 * time.Second)
		for {
			s, e := rt.Snapshot("p")
			if e == nil && len(s.Active) == 1 && s.Active[0].UDPAvailable {
				break
			}
			if time.Now().After(until) {
				t.Fatalf("UDP qualification: %+v %v", s, e)
			}
			time.Sleep(10 * time.Millisecond)
		}
		_, targetPort, e := net.SplitHostPort(fixture.EchoAddress)
		if e != nil {
			t.Fatal(e)
		}
		port, e := strconv.Atoi(targetPort)
		if e != nil {
			t.Fatal(e)
		}
		send := func(marker string, wantReply bool) {
			t.Helper()
			c, e := net.DialTimeout("tcp4", addr, time.Second)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(3 * time.Second))
			_, _ = c.Write([]byte{5, 1, 0})
			reply := make([]byte, 2)
			if _, e = io.ReadFull(c, reply); e != nil || reply[1] != 0 {
				t.Fatalf("auth %v %v", reply, e)
			}
			_, _ = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
			response := make([]byte, 10)
			if _, e = io.ReadFull(c, response); e != nil || response[1] != 0 {
				t.Fatalf("associate %v %v", response, e)
			}
			relay := &net.UDPAddr{IP: net.IP(response[4:8]), Port: int(binary.BigEndian.Uint16(response[8:]))}
			u, e := net.DialUDP("udp4", nil, relay)
			if e != nil {
				t.Fatal(e)
			}
			defer u.Close()
			_ = u.SetDeadline(time.Now().Add(700 * time.Millisecond))
			pkt := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(port >> 8), byte(port)}
			pkt = append(pkt, marker...)
			before := fixture.Relayed.Load()
			if _, e = u.Write(pkt); e != nil {
				t.Fatal(e)
			}
			buf := make([]byte, 1024)
			n, e := u.Read(buf)
			if wantReply {
				if e != nil || !bytes.HasSuffix(buf[:n], []byte(marker)) || fixture.Relayed.Load() <= before {
					t.Fatalf("proxy UDP reply %q: %v", buf[:n], e)
				}
			} else if e == nil {
				t.Fatalf("blocked UDP replied %q", buf[:n])
			}
			timer := time.NewTimer(500 * time.Millisecond)
			defer timer.Stop()
			found := false
			for {
				select {
				case p := <-packets:
					if captureDestination(p, "ipv4", "udp", port, []byte(marker)) {
						found = true
					}
				case <-timer.C:
					if dropped.Load() != 0 {
						t.Fatal("capture queue overflow")
					}
					if found != wantReply {
						t.Fatalf("destination captured %v, want %v", found, wantReply)
					}
					return
				}
			}
		}
		send("udp-proxy-before-reload", true)
		blocked := *cfg
		blocked.Policies = []config.Policy{{Name: "p", DefaultAction: "block"}}
		if e = router.Reload(&blocked); e != nil {
			t.Fatal(e)
		}
		send("udp-block-after-reload", false)
		if e = router.Reload(cfg); e != nil {
			t.Fatal(e)
		}
		send("udp-proxy-after-reload", true)
	})

	t.Run("strict-affinity-expiry-ipv4-tcp", func(t *testing.T) {
		received := make(chan string, 8)
		handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			_, _ = fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			line, e := b.ReadString('\n')
			if e != nil {
				return
			}
			if strings.HasPrefix(line, "GET ") {
				for {
					h, e := b.ReadString('\n')
					if e != nil || h == "\r\n" {
						break
					}
				}
				_, _ = fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
				return
			}
			received <- line
		})
		first, second := httptest.NewServer(handler), httptest.NewServer(handler)
		defer first.Close()
		defer second.Close()
		dir := t.TempDir()
		if e := os.Chmod(dir, 0700); e != nil {
			t.Fatal(e)
		}
		t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
		path := filepath.Join(dir, "source")
		if e := os.WriteFile(path, []byte(first.URL), 0600); e != nil {
			t.Fatal(e)
		}
		dest, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer dest.Close()
		port := dest.Addr().(*net.TCPAddr).Port
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		addr := l.Addr().String()
		l.Close()
		cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "sticky", StickyStrict: true, StickyTTLSeconds: 5}}, Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
		selected := make(chan string, 8)
		rt, e := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { selected <- id }})
		if e != nil {
			t.Fatal(e)
		}
		defer rt.Close()
		until := time.Now().Add(5 * time.Second)
		for {
			s, e := rt.Snapshot("p")
			if e == nil && s.Complete && len(s.Active) == 1 {
				break
			}
			if time.Now().After(until) {
				t.Fatalf("initial qualification: %+v %v", s, e)
			}
			time.Sleep(10 * time.Millisecond)
		}
		send := func(marker string) error {
			d, e := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
			if e != nil {
				return e
			}
			c, e := d.Dial("tcp", dest.Addr().String())
			if e != nil {
				return e
			}
			defer c.Close()
			_, e = io.WriteString(c, marker+"\n")
			return e
		}
		noDirect := func(marker string) {
			t.Helper()
			timer := time.NewTimer(500 * time.Millisecond)
			defer timer.Stop()
			for {
				select {
				case p := <-packets:
					if captureDestination(p, "ipv4", "tcp", port, []byte(marker)) {
						t.Fatalf("direct payload observed: %s", marker)
					}
				case <-timer.C:
					if dropped.Load() != 0 {
						t.Fatal("capture queue overflow")
					}
					return
				}
			}
		}
		assignedAt := time.Now()
		if e = send("sticky-first"); e != nil {
			t.Fatal(e)
		}
		var firstID string
		select {
		case firstID = <-selected:
		case <-time.After(time.Second):
			t.Fatal("first selection missing")
		}
		select {
		case got := <-received:
			if got != "sticky-first\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("first proxy marker missing")
		}
		noDirect("sticky-first")
		if e = os.WriteFile(path, []byte(second.URL), 0600); e != nil {
			t.Fatal(e)
		}
		if e = rt.RefreshSources(context.Background()); e != nil {
			t.Fatal(e)
		}
		snap, e := rt.Snapshot("p")
		if e != nil || len(snap.Active) != 1 || snap.Active[0].ID == firstID {
			t.Fatalf("replacement not qualified: %+v %v", snap, e)
		}
		secondID := snap.Active[0].ID
		if time.Since(assignedAt) > 3*time.Second {
			t.Fatal("fixture did not reach blocked check within TTL margin")
		}
		_ = send("sticky-before-expiry")
		noDirect("sticky-before-expiry")
		select {
		case id := <-selected:
			t.Fatalf("strict assignment selected %s before expiry", id)
		default:
		}
		select {
		case got := <-received:
			t.Fatalf("strict assignment reached upstream before expiry: %q", got)
		default:
		}
		if delay := time.Until(assignedAt.Add(6 * time.Second)); delay > 0 {
			time.Sleep(delay)
		}
		if e = send("sticky-after-expiry"); e != nil {
			t.Fatal(e)
		}
		select {
		case id := <-selected:
			if id != secondID {
				t.Fatalf("selected %s, expected replacement %s", id, secondID)
			}
		case <-time.After(time.Second):
			t.Fatal("replacement selection missing")
		}
		select {
		case got := <-received:
			if got != "sticky-after-expiry\n" {
				t.Fatalf("upstream got %q", got)
			}
		case <-time.After(time.Second):
			t.Fatal("replacement marker missing")
		}
		noDirect("sticky-after-expiry")
	})

	t.Run("cold-start-held-source-ipv4-tcp", func(t *testing.T) {
		stalled, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer stalled.Close()
		entered, release := make(chan struct{}), make(chan struct{})
		go func() {
			c, e := stalled.Accept()
			if e != nil {
				return
			}
			defer c.Close()
			close(entered)
			<-release
		}()
		defer close(release)
		path := filepath.Join(t.TempDir(), "source")
		if e = os.WriteFile(path, []byte("https://"+stalled.Addr().String()), 0600); e != nil {
			t.Fatal(e)
		}
		dest, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer dest.Close()
		port := dest.Addr().(*net.TCPAddr).Port
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		addr := l.Addr().String()
		l.Close()
		cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
		rt, e := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
		if e != nil {
			t.Fatal(e)
		}
		defer rt.Close()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("source request did not start")
		}
		snap, e := rt.Snapshot("p")
		if e != nil || snap.Complete || len(snap.Active) != 0 {
			t.Fatalf("pool unexpectedly ready: %+v %v", snap, e)
		}
		marker := []byte("cold-start-protected-marker")
		d, e := proxy.SOCKS5("tcp", addr, nil, &net.Dialer{Timeout: time.Second})
		if e != nil {
			t.Fatal(e)
		}
		c, e := d.Dial("tcp", dest.Addr().String())
		if e == nil {
			_, _ = c.Write(marker)
			c.Close()
		}
		timer := time.NewTimer(500 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case p := <-packets:
				if captureDestination(p, "ipv4", "tcp", port, marker) {
					t.Fatal("cold-start direct payload observed")
				}
			case <-timer.C:
				if dropped.Load() != 0 {
					t.Fatal("capture queue overflow")
				}
				return
			}
		}
	})

}

// Ethernet header followed by an unfragmented IPv4 or IPv6 TCP/UDP packet.
func captureDestination(p []byte, family, transport string, port int, marker []byte) bool {
	if len(p) < 54 {
		return false
	}
	off := 14
	var proto byte
	if family == "ipv4" {
		if p[off]>>4 != 4 {
			return false
		}
		proto = p[off+9]
		off += int(p[off]&15) * 4
	} else {
		if p[off]>>4 != 6 || len(p) < off+40 {
			return false
		}
		proto = p[off+6]
		off += 40
	}
	want := byte(6)
	if transport == "udp" {
		want = 17
	}
	if proto != want || len(p) < off+4 || int(binary.BigEndian.Uint16(p[off+2:off+4])) != port {
		return false
	}
	return bytes.Contains(p[off+4:], marker)
}
