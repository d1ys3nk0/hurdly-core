package engine_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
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
