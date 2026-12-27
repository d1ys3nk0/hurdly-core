package engine_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
)

func TestExplicitDirectFallbackOnly(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "reached") }))
	defer origin.Close()
	for _, tc := range []struct {
		name     string
		disabled bool
		fallback string
		want     bool
	}{
		{"default", false, "", false}, {"disabled alone", true, "", false}, {"explicit", true, "direct", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := listener.Addr().String()
			listener.Close()
			enabled := !tc.disabled
			cfg := &config.Config{Policies: []config.Policy{{Name: "p", KillSwitch: &enabled, Fallback: tc.fallback}}, Listeners: []config.Listener{{Name: "in", Type: "http", Listen: addr, Pool: "missing", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
			instance, err := engine.StartPortable(context.Background(), cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer instance.Close()
			client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr})}, Timeout: time.Second}
			response, err := client.Get(origin.URL)
			reached := false
			if err == nil {
				defer response.Body.Close()
				b, _ := io.ReadAll(response.Body)
				reached = string(b) == "reached"
			}
			if reached != tc.want {
				t.Fatalf("reached = %v, want %v (err %v)", reached, tc.want, err)
			}
		})
	}
}

func TestBlockedCounterDoesNotExposeDestination(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Pools: []config.Pool{{Name: "p"}}, Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "in", Type: "http", Listen: addr, Pool: "p", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr})}, Timeout: time.Second}
	response, _ := client.Get("http://private.example.test/")
	if response != nil {
		response.Body.Close()
	}
	counts := rt.BlockedReasons()
	if counts["pool_unavailable"]+counts["generation_unavailable"] != 1 {
		t.Fatalf("blocked counts = %v", counts)
	}
	for reason := range counts {
		if reason != "pool_unavailable" && reason != "generation_unavailable" {
			t.Fatalf("unexpected reason %q", reason)
		}
	}
}

func TestUDPExplicitFallbackAndPinRestrictions(t *testing.T) {
	origin, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer origin.Close()
	received := make(chan string, 8)
	go func() {
		b := make([]byte, 128)
		for {
			n, peer, e := origin.ReadFromUDP(b)
			if e != nil {
				return
			}
			received <- string(b[:n])
			_, _ = origin.WriteToUDP(b[:n], peer)
		}
	}()
	for _, tc := range []struct {
		name, fallback, strategy string
		strict, want             bool
	}{
		{"disabled alone", "", "", false, false}, {"explicit", "direct", "", false, true},
		{"manual", "direct", "manual", false, false}, {"strict sticky", "direct", "sticky", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, e := net.Listen("tcp4", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			addr := l.Addr().String()
			l.Close()
			enabled := false
			cfg := &config.Config{Pools: []config.Pool{{Name: "p", Strategy: tc.strategy, StickyStrict: tc.strict}}, Policies: []config.Policy{{Name: "r", KillSwitch: &enabled, Fallback: tc.fallback}}, Listeners: []config.Listener{{Name: "in", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
			instance, e := engine.StartPortable(context.Background(), cfg, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer instance.Close()
			control, e := net.DialTimeout("tcp", addr, time.Second)
			if e != nil {
				t.Fatal(e)
			}
			defer control.Close()
			_ = control.SetDeadline(time.Now().Add(2 * time.Second))
			_, _ = control.Write([]byte{5, 1, 0})
			reply := make([]byte, 2)
			if _, e = io.ReadFull(control, reply); e != nil || reply[1] != 0 {
				t.Fatalf("greeting: %v %v", reply, e)
			}
			_, _ = control.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
			response := make([]byte, 10)
			if _, e = io.ReadFull(control, response); e != nil || response[1] != 0 {
				t.Fatalf("associate: %v %v", response, e)
			}
			relay := &net.UDPAddr{IP: net.IP(response[4:8]), Port: int(response[8])<<8 | int(response[9])}
			udp, e := net.DialUDP("udp4", nil, relay)
			if e != nil {
				t.Fatal(e)
			}
			defer udp.Close()
			_, port, _ := net.SplitHostPort(origin.LocalAddr().String())
			n, _ := strconv.Atoi(port)
			payload := []byte(tc.name)
			packet := append([]byte{0, 0, 0, 1, 127, 0, 0, 1, byte(n >> 8), byte(n)}, payload...)
			if _, e = udp.Write(packet); e != nil {
				t.Fatal(e)
			}
			select {
			case got := <-received:
				if !tc.want || got != tc.name {
					t.Fatalf("unexpected direct datagram %q", got)
				}
			case <-time.After(300 * time.Millisecond):
				if tc.want {
					t.Fatal("explicit fallback did not reach origin")
				}
			}
		})
	}
}
