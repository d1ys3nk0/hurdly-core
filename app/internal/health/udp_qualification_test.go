package health_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	. "github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

func TestUDPQualificationDoesNotChangeTCPAdmission(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer server.Close()
	sock, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	go func() {
		b := make([]byte, 32)
		for {
			n, addr, err := sock.ReadFrom(b)
			if err != nil {
				return
			}
			if string(b[:n]) == "ping" {
				_, _ = sock.WriteTo([]byte("pong"), addr)
			}
		}
	}()
	instance, err := engine.Start(context.Background(), []byte(`{"outbounds":[{"type":"direct","tag":"candidate"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	out, _ := instance.Outbound().Outbound("candidate")
	route, err := NewRoute(out)
	if err != nil {
		t.Fatal(err)
	}
	p := Profile{Name: "fixture", Rounds: 1, Successes: 1, Targets: []Target{{Required: true, Probe: Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	check := func(want bool) {
		t.Helper()
		d, e := new(Monitor).Evaluate(context.Background(), route, p, 0)
		if e != nil || !d.Eligible || d.UDPAvailable != want {
			t.Fatalf("decision=%+v err=%v", d, e)
		}
	}
	check(false)
	p.UDP = &UDPProbe{Address: sock.LocalAddr().String(), Request: "ping", Expected: "pong", Timeout: time.Second}
	check(true)
	p.UDP.Expected = "different"
	check(false)
}
