package health

import (
	"context"
	"errors"
	"fmt"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMissingRouteCannotReachProvider(t *testing.T) {
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits++; _, _ = w.Write([]byte("ok")) }))
	defer server.Close()
	_, err := NewRoute(nil)
	if err == nil {
		t.Fatal("missing candidate accepted")
	}
	if hits != 0 {
		t.Fatal("provider reached without candidate")
	}
	_ = context.Background()
	_ = time.Second
}

func TestCandidateProxyProfiles(t *testing.T) {
	var proxyHits, generalHits, appHits atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "identity" {
			t.Error("missing identity encoding")
		}
		if r.URL.Path == "/app" {
			appHits.Add(1)
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		generalHits.Add(1)
		_, _ = w.Write([]byte("test"))
	}))
	defer provider.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT required", 405)
			return
		}
		upstream, err := net.Dial("tcp", r.Host)
		if err != nil {
			http.Error(w, "connect failed", 502)
			return
		}
		client, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			upstream.Close()
			return
		}
		_, _ = client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		go func() { _, _ = io.Copy(upstream, client); upstream.Close() }()
		go func() { _, _ = io.Copy(client, upstream); client.Close() }()
	}))
	defer proxy.Close()
	addr := strings.TrimPrefix(proxy.URL, "http://")
	host, portText, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(portText)
	cfg := fmt.Sprintf(`{"outbounds":[{"type":"http","tag":"candidate","server":%q,"server_port":%d},{"type":"direct","tag":"reference"}]}`, host, port)
	box, err := engine.Start(context.Background(), []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, ok := box.Outbound().Outbound("candidate")
	if !ok {
		t.Fatal("candidate missing")
	}
	route, err := NewRoute(out)
	if err != nil {
		t.Fatal(err)
	}
	general := Probe{URL: provider.URL + "/general", Status: 200, Bytes: 4, Timeout: time.Second}
	app := Probe{URL: provider.URL + "/app", Status: 200, Bytes: 4, Timeout: time.Second}
	m := new(Monitor)
	a, err := m.Evaluate(context.Background(), route, Profile{Name: "general", Rounds: 1, Successes: 1, Targets: []Target{{Probe: general, Required: true}}}, time.Minute)
	if err != nil || !a.Eligible {
		t.Fatalf("general: %+v %v", a, err)
	}
	b, err := m.Evaluate(context.Background(), route, Profile{Name: "app", Rounds: 1, Successes: 1, Targets: []Target{{Probe: general, Required: true}, {Probe: app, Required: true}}}, time.Minute)
	if err != nil || b.Eligible {
		t.Fatalf("app: %+v %v", b, err)
	}
	if proxyHits.Load() != 2 || generalHits.Load() != 1 || appHits.Load() != 1 {
		t.Fatalf("unexpected transfers proxy=%d general=%d app=%d", proxyHits.Load(), generalHits.Load(), appHits.Load())
	}
	proxy.Close()
	failed, err := new(Monitor).Evaluate(context.Background(), route, Profile{Name: "offline", Rounds: 1, Successes: 1, Targets: []Target{{Probe: general, Required: true}}}, 0)
	if err != nil || failed.Eligible || generalHits.Load() != 1 {
		t.Fatalf("proxy failure reached provider: %+v %v", failed, err)
	}
	referenceOut, ok := box.Outbound().Outbound("reference")
	if !ok {
		t.Fatal("missing reference")
	}
	reference, _ := NewRoute(referenceOut)
	ref, err := new(Monitor).Evaluate(context.Background(), reference, Profile{Name: "reference", Rounds: 1, Successes: 1, Targets: []Target{{Probe: general, Required: true}}}, 0)
	if err != nil || Compare(failed.Results[0][0], ref.Results[0][0]) != CandidatePathFailed {
		t.Fatalf("candidate evidence: %+v %v", ref, err)
	}
	provider.Close()
	ref, err = new(Monitor).Evaluate(context.Background(), reference, Profile{Name: "reference", Rounds: 1, Successes: 1, Targets: []Target{{Probe: general, Required: true}}}, 0)
	if err != nil || Compare(failed.Results[0][0], ref.Results[0][0]) != Inconclusive {
		t.Fatalf("provider outage evidence: %+v %v", ref, err)
	}

}

func TestResponseValidationAndCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/range":
			w.Header().Set("Content-Range", "bytes 0-3/8")
			w.WriteHeader(206)
			_, _ = w.Write([]byte("test"))
		case "/duplicate":
			w.Header().Add("Content-Encoding", "identity")
			w.Header().Add("Content-Encoding", "gzip")
			_, _ = w.Write([]byte("test"))
		case "/encoded":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write([]byte("test"))
		case "/redirect":
			http.Redirect(w, r, "/range", 302)
		case "/slow":
			<-r.Context().Done()
		default:
			_, _ = w.Write([]byte("extra"))
		}
	}))
	defer server.Close()
	box, err := engine.Start(context.Background(), []byte(`{"outbounds":[{"type":"direct","tag":"candidate"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, _ := box.Outbound().Outbound("candidate")
	route, _ := NewRoute(out)
	for _, tc := range []struct {
		name string
		p    Probe
		ok   bool
	}{
		{"range", Probe{URL: server.URL + "/range", Status: 206, Bytes: 4, Range: "bytes=0-3", ContentRange: "bytes 0-3/8", Timeout: time.Second}, true},
		{"wrong range", Probe{URL: server.URL + "/range", Status: 206, Bytes: 4, Range: "bytes=0-3", ContentRange: "bytes 1-4/8", Timeout: time.Second}, false},
		{"duplicate encoding", Probe{URL: server.URL + "/duplicate", Status: 200, Bytes: 4, Timeout: time.Second}, false},
		{"encoded", Probe{URL: server.URL + "/encoded", Status: 200, Bytes: 4, Timeout: time.Second}, false},
		{"redirect", Probe{URL: server.URL + "/redirect", Status: 206, Bytes: 4, Timeout: time.Second}, false},
		{"size", Probe{URL: server.URL, Status: 200, Bytes: 4, Timeout: time.Second}, false},
		{"deadline", Probe{URL: server.URL + "/slow", Status: 200, Bytes: 4, Timeout: 20 * time.Millisecond}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, e := new(Monitor).Evaluate(context.Background(), route, Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []Target{{Probe: tc.p, Required: true}}}, 0)
			if e != nil || d.Eligible != tc.ok {
				t.Fatalf("decision=%+v err=%v", d, e)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = new(Monitor).Evaluate(ctx, route, Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []Target{{Probe: Probe{URL: server.URL, Status: 200, Bytes: 4, Timeout: time.Second}, Required: true}}}, 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestUDPReplyAndOptionalThreshold(t *testing.T) {
	sock, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	go func() {
		b := make([]byte, 32)
		n, addr, e := sock.ReadFrom(b)
		if e == nil && string(b[:n]) == "ping" {
			_, _ = sock.WriteTo([]byte("pong"), addr)
		}
	}()
	box, err := engine.Start(context.Background(), []byte(`{"outbounds":[{"type":"direct","tag":"candidate"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, _ := box.Outbound().Outbound("candidate")
	route, _ := NewRoute(out)
	if err = route.UDP(context.Background(), sock.LocalAddr().String(), []byte("ping"), []byte("pong"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err = route.UDP(context.Background(), sock.LocalAddr().String(), []byte("ping"), []byte("pong"), 20*time.Millisecond); err == nil {
		t.Fatal("missing reply accepted")
	}
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/optional" {
			w.WriteHeader(503)
			return
		}
		if hits.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()
	good := Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}
	optional := Probe{URL: server.URL + "/optional", Status: 200, Bytes: 2, Timeout: time.Second}
	d, err := new(Monitor).Evaluate(context.Background(), route, Profile{Name: "threshold", Rounds: 3, Successes: 2, Targets: []Target{{Probe: good, Required: true}, {Probe: optional}}}, 0)
	if err != nil || !d.Eligible || hits.Load() != 3 {
		t.Fatalf("threshold: %+v %v hits=%d", d, err, hits.Load())
	}
}

func TestUDPThroughSOCKSCandidate(t *testing.T) {
	provider, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()
	received := make(chan string, 1)
	go func() {
		b := make([]byte, 16)
		n, peer, e := provider.ReadFrom(b)
		if e == nil {
			received <- string(b[:n])
			_, _ = provider.WriteTo([]byte("pong"), peer)
		}
	}()
	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	inbound := reserve.Addr().String()
	_, portText, _ := net.SplitHostPort(inbound)
	port, _ := strconv.Atoi(portText)
	reserve.Close()
	observer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	connections := make(chan struct{}, 1)
	go func() {
		c, e := observer.Accept()
		if e != nil {
			return
		}
		connections <- struct{}{}
		up, e := net.Dial("tcp", inbound)
		if e != nil {
			c.Close()
			return
		}
		go func() { _, _ = io.Copy(up, c); up.Close() }()
		_, _ = io.Copy(c, up)
		c.Close()
	}()
	host, proxyPortText, _ := net.SplitHostPort(observer.Addr().String())
	proxyPort, _ := strconv.Atoi(proxyPortText)
	cfg := fmt.Sprintf(`{"log":{"disabled":true},"inbounds":[{"type":"socks","listen":"127.0.0.1","listen_port":%d}],"outbounds":[{"type":"direct","tag":"relay"},{"type":"socks","tag":"candidate","server":%q,"server_port":%d}],"route":{"final":"relay"}}`, port, host, proxyPort)
	box, err := engine.Start(context.Background(), []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, ok := box.Outbound().Outbound("candidate")
	if !ok {
		t.Fatal("missing candidate")
	}
	route, err := NewRoute(out)
	if err != nil {
		t.Fatal(err)
	}
	if err = route.UDP(context.Background(), provider.LocalAddr().String(), []byte("ping"), []byte("pong"), time.Second); err != nil {
		t.Fatal(err)
	}
	select {
	case <-connections:
	default:
		t.Fatal("SOCKS candidate was bypassed")
	}
	select {
	case got := <-received:
		if got != "ping" {
			t.Fatal(got)
		}
	default:
		t.Fatal("provider did not receive request")
	}
}

func TestFailureEvidence(t *testing.T) {
	if got := Compare(Measurement{OK: false}, Measurement{OK: true}); got != CandidatePathFailed {
		t.Fatalf("candidate path: %s", got)
	}
	if got := Compare(Measurement{OK: false}, Measurement{OK: false}); got != Inconclusive {
		t.Fatalf("shared outage: %s", got)
	}
	if got := Compare(Measurement{OK: true}, Measurement{OK: false}); got != Healthy {
		t.Fatalf("successful candidate: %s", got)
	}
}

// A controlled SOCKS relay observes the datagram itself, independent of its
// TCP control handshake.
func TestUDPDatagramTraversesRelay(t *testing.T) {
	provider, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()
	go func() {
		b := make([]byte, 128)
		n, a, e := provider.ReadFrom(b)
		if e == nil && string(b[:n]) == "ping" {
			_, _ = provider.WriteTo([]byte("pong"), a)
		}
	}()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	relay, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()
	seen := make(chan bool, 1)
	go func() {
		c, e := tcp.Accept()
		if e != nil {
			return
		}
		defer c.Close()
		b := make([]byte, 512)
		if _, e = io.ReadFull(c, b[:2]); e != nil {
			return
		}
		if _, e = io.ReadFull(c, b[:int(b[1])]); e != nil {
			return
		}
		_, _ = c.Write([]byte{5, 0})
		if _, e = io.ReadFull(c, b[:4]); e != nil {
			return
		}
		atyp := b[3]
		size := 6
		if atyp == 3 {
			if _, e = io.ReadFull(c, b[:1]); e != nil {
				return
			}
			size = int(b[0]) + 2
		} else if atyp == 4 {
			size = 18
		} else if atyp != 1 {
			return
		}
		if _, e = io.ReadFull(c, b[:size]); e != nil {
			return
		}
		a := relay.LocalAddr().(*net.UDPAddr)
		_, _ = c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, byte(a.Port >> 8), byte(a.Port)})
		_, _ = c.Read(b)
	}()
	go func() {
		b := make([]byte, 512)
		n, client, e := relay.ReadFrom(b)
		if e != nil {
			return
		}
		seen <- n >= 10 && string(b[10:n]) == "ping"
		if n < 10 {
			return
		}
		upstream, e := net.Dial("udp", provider.LocalAddr().String())
		if e != nil {
			return
		}
		defer upstream.Close()
		_, _ = upstream.Write(b[10:n])
		_ = upstream.SetDeadline(time.Now().Add(time.Second))
		nr, e := upstream.Read(b[10:])
		if e == nil {
			_, _ = relay.WriteTo(b[:10+nr], client)
		}
	}()
	host, portText, _ := net.SplitHostPort(tcp.Addr().String())
	port, _ := strconv.Atoi(portText)
	cfg := fmt.Sprintf(`{"log":{"disabled":true},"outbounds":[{"type":"socks","tag":"candidate","server":%q,"server_port":%d}]}`, host, port)
	box, err := engine.Start(context.Background(), []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, _ := box.Outbound().Outbound("candidate")
	route, _ := NewRoute(out)
	if err = route.UDP(context.Background(), provider.LocalAddr().String(), []byte("ping"), []byte("pong"), time.Second); err != nil {
		t.Fatal(err)
	}
	select {
	case ok := <-seen:
		if !ok {
			t.Fatal("wrong relay datagram")
		}
	default:
		t.Fatal("relay saw no datagram")
	}
}

func TestCacheBoundsAndDisabled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer server.Close()
	box, err := engine.Start(context.Background(), []byte(`{"log":{"disabled":true},"outbounds":[{"type":"direct","tag":"candidate"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, _ := box.Outbound().Outbound("candidate")
	route, _ := NewRoute(out)
	m := new(Monitor)
	p := Profile{Name: "cache", Rounds: 1, Successes: 1, Targets: []Target{{Required: true, Probe: Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	if _, err = m.Evaluate(context.Background(), route, p, 0); err != nil || len(m.cache) != 0 {
		t.Fatalf("disabled cache: %v size %d", err, len(m.cache))
	}
	for i := 0; i < 1030; i++ {
		p.Targets[0].Probe.URL = fmt.Sprintf("%s/?n=%d", server.URL, i)
		if _, err = m.Evaluate(context.Background(), route, p, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.cache) > 1024 {
		t.Fatalf("cache grew to %d", len(m.cache))
	}
}

func TestOlderMeasurementCannotOverwriteNewer(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if count.Add(1) == 1 {
			close(entered)
			<-release
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()
	box, err := engine.Start(context.Background(), []byte(`{"log":{"disabled":true},"outbounds":[{"type":"direct","tag":"candidate"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	out, _ := box.Outbound().Outbound("candidate")
	route, _ := NewRoute(out)
	m := new(Monitor)
	p := Profile{Name: "race", Rounds: 1, Successes: 1, Targets: []Target{{Required: true, Probe: Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	done := make(chan error, 1)
	go func() { _, e := m.Evaluate(context.Background(), route, p, time.Minute); done <- e }()
	<-entered
	newer, err := m.Evaluate(context.Background(), route, p, time.Minute)
	if err != nil || !newer.Eligible {
		t.Fatalf("newer: %+v %v", newer, err)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	cached, err := m.Evaluate(context.Background(), route, p, time.Minute)
	if err != nil || !cached.Eligible || count.Load() != 2 {
		t.Fatalf("cache overwritten: %+v %v calls=%d", cached, err, count.Load())
	}
}
