package engine_test

import (
	"bufio"
	"context"
	"fmt"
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

func TestPortableLeastConnectionsTracksOpenStreams(t *testing.T) {
	exit := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			if r.Host == "fail.test:80" {
				fmt.Fprint(c, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
				return
			}
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e != nil {
				return
			}
			req.Body.Close()
			if req.URL.Path == "/health" {
				fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
				return
			}
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\nx")
			var x [1]byte
			c.Read(x[:])
		}))
	}
	a, b := exit(), exit()
	defer a.Close()
	defer b.Close()
	paths := []string{filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")}
	for i, u := range []string{a.URL, b.URL} {
		if err := os.WriteFile(paths[i], []byte(u), 0600); err != nil {
			t.Fatal(err)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "a", Path: paths[0]}, {Name: "b", Path: paths[1]}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"a", "b"}, HealthProfile: "h", Strategy: "least-connections"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 10)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if s.Complete && len(s.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
	open := func() (net.Conn, string) {
		c, e := net.DialTimeout("tcp", addr, time.Second)
		if e != nil {
			t.Fatal(e)
		}
		fmt.Fprint(c, "CONNECT example.test:80 HTTP/1.1\r\nHost: example.test:80\r\n\r\n")
		reader := bufio.NewReader(c)
		tunnel, e := http.ReadResponse(reader, nil)
		if e != nil || tunnel.StatusCode != 200 {
			t.Fatalf("CONNECT: %v", e)
		}
		fmt.Fprint(c, "GET /hold HTTP/1.1\r\nHost: example.test\r\n\r\n")
		resp, e := http.ReadResponse(reader, nil)
		if e != nil {
			t.Fatal(e)
		}
		if resp.StatusCode != 200 {
			t.Fatal(resp.Status)
		}
		select {
		case id := <-events:
			return c, id
		case <-time.After(time.Second):
			t.Fatal("missing selection")
			return nil, ""
		}
	}
	c1, id1 := open()
	defer c1.Close()
	c2, id2 := open()
	defer c2.Close()
	if id1 == id2 {
		t.Fatal("second stream selected occupied exit")
	}
	c1.Close()
	time.Sleep(100 * time.Millisecond)
	c3, id3 := open()
	defer c3.Close()
	if id3 != id1 {
		t.Fatal("closed stream load was retained")
	}
	c3.Close()
	time.Sleep(100 * time.Millisecond)
	failed, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(failed, "CONNECT fail.test:80 HTTP/1.1\r\nHost: fail.test:80\r\n\r\n")
	failed.SetReadDeadline(time.Now().Add(time.Second))
	_, _ = http.ReadResponse(bufio.NewReader(failed), nil)
	failed.Close()
	select {
	case id := <-events:
		if id != id1 {
			t.Fatal("failure used unexpected exit")
		}
	case <-time.After(time.Second):
		t.Fatal("missing failed dial selection")
	}
	c4, id4 := open()
	if id4 != id1 {
		t.Fatal("dial failure retained load")
	}
	c4.Close()
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test/hold", nil)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr}), DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	select {
	case id := <-events:
		if id != id1 {
			t.Fatal("cancelled flow used unexpected exit")
		}
	case <-time.After(time.Second):
		t.Fatal("missing cancelled flow selection")
	}
	cancel()
	resp.Body.Close()
	time.Sleep(100 * time.Millisecond)
	c5, id5 := open()
	defer c5.Close()
	if id5 != id1 {
		t.Fatal("cancelled flow retained load")
	}
}
