package health

import (
	"context"
	"fmt"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type localOutbound struct{ adapter.Outbound }

func (localOutbound) DialContext(ctx context.Context, network string, address M.Socksaddr) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, address.String())
}
func TestCacheBoundsAndDisabled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer server.Close()
	route, _ := NewRoute(localOutbound{})
	var err error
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

func TestAnyRequiredTargetPerRound(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer good.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", 503) }))
	defer bad.Close()
	route, _ := NewRoute(localOutbound{})
	p := Profile{Name: "providers", Rounds: 3, Successes: 2, AnyRequired: true, Targets: []Target{
		{Required: true, Probe: Probe{URL: good.URL, Status: 200, Bytes: 2, Timeout: time.Second}},
		{Required: true, Probe: Probe{URL: bad.URL, Status: 200, Bytes: 2, Timeout: time.Second}},
	}}
	result, err := new(Monitor).Evaluate(context.Background(), route, p, 0)
	if err != nil || !result.Eligible {
		t.Fatalf("one provider is healthy: eligible=%v err=%v", result.Eligible, err)
	}
	p.Targets[0].Probe.URL = bad.URL
	result, err = new(Monitor).Evaluate(context.Background(), route, p, 0)
	if err != nil || result.Eligible {
		t.Fatalf("all providers are down: eligible=%v err=%v", result.Eligible, err)
	}
}

func TestDirectReferenceSupportsUDP(t *testing.T) {
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		b := make([]byte, 16)
		n, addr, err := conn.ReadFrom(b)
		if err == nil {
			_, _ = conn.WriteTo(b[:n], addr)
		}
	}()
	if err := NewDirectReference().UDP(context.Background(), conn.LocalAddr().String(), []byte("ping"), []byte("ping"), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestAnyRequiredDoesNotCountDifferentSuccessRoundsTwice(t *testing.T) {
	var n atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1) == 1 {
			_, _ = w.Write([]byte("ok"))
			return
		}
		http.Error(w, "down", 503)
	}))
	defer a.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", 503) }))
	defer bad.Close()
	route, _ := NewRoute(localOutbound{})
	p := Profile{Name: "providers", Rounds: 3, Successes: 2, AnyRequired: true, Targets: []Target{{Required: true, Probe: Probe{URL: a.URL, Status: 200, Bytes: 2, Timeout: time.Second}}, {Required: true, Probe: Probe{URL: bad.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	d, err := new(Monitor).Evaluate(context.Background(), route, p, 0)
	if err != nil || d.Eligible {
		t.Fatalf("one successful round: eligible=%v err=%v", d.Eligible, err)
	}
}
