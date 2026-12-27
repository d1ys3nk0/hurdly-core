package engine_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

func TestPortableLiveOverrides(t *testing.T) {
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, err := http.ReadRequest(bufio.NewReader(b))
		if err != nil {
			return
		}
		req.Body.Close()
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
	}))
	defer exit.Close()
	direct := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "direct") }))
	defer direct.Close()
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	if err := os.WriteFile(source, []byte(exit.URL), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: source}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "policy", Rules: []config.Rule{{Name: "direct", IP: "127.0.0.1", Action: "direct"}}}}, Listeners: []config.Listener{{Name: "in", Type: "http", Listen: addr, Pool: "p", Policy: "policy", AllowedSources: []string{"127.0.0.0/8"}}}}
	path := filepath.Join(dir, "rules.json")
	d, err := routing.NewDispatcher(cfg, path)
	if err != nil {
		t.Fatal(err)
	}
	type event struct {
		decision routing.Decision
		id       string
	}
	events := make(chan event, 4)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{Decider: d, OnSelected: func(decision routing.Decision, id string) { events <- event{decision, id} }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	var id string
	for {
		s, e := rt.Snapshot("p")
		if e == nil && s.Complete && len(s.Active) == 1 {
			id = s.Active[0].ID
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification incomplete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	rules := []config.Rule{{Name: "override", Domain: "example.test", Action: "proxy"}}
	if err := d.Update("policy", rules); err != nil {
		t.Fatal(err)
	}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr}), DisableKeepAlives: true}, Timeout: 3 * time.Second}
	request := func(target, want string) {
		t.Helper()
		resp, e := client.Get(target)
		if e != nil {
			t.Fatal(e)
		}
		b, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		if e != nil || string(b) != want {
			t.Fatalf("response %q: %v", b, e)
		}
	}
	request("http://example.test/", "x")
	select {
	case e := <-events:
		if e.id != id || e.decision.Inbound != "in" || e.decision.Pool != "p" || e.decision.Rule != "override" {
			t.Fatalf("selection %+v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("missing selection")
	}
	if err := d.Update("policy", []config.Rule{{CIDR: "invalid", Action: "proxy"}}); err == nil {
		t.Fatal("invalid replacement accepted")
	}
	request("http://example.test/", "x")
	<-events
	request(direct.URL, "direct")
	select {
	case e := <-events:
		t.Fatalf("direct selected exit %+v", e)
	default:
	}
	restored, err := routing.NewDispatcher(cfg, path)
	if err != nil {
		t.Fatal(err)
	}
	if got := restored.Decide("in", "example.test"); got.Rule != "override" || got.Pool != "p" {
		t.Fatalf("reload %+v", got)
	}
	if got := restored.Decide("in", "127.0.0.1"); got.Action != "direct" {
		t.Fatalf("direct reload %+v", got)
	}
}
