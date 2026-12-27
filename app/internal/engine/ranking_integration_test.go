package engine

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
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

// A connection carries the identity of its original exit even after rankings reverse.
func TestDynamicRankingPreservesOpenTunnel(t *testing.T) {
	var reversed atomic.Bool
	var sources []config.Source
	for i, name := range []string{"a", "b"} {
		exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(20 * time.Second))
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			for {
				req, err := http.ReadRequest(rw.Reader)
				if err != nil {
					return
				}
				req.Body.Close()
				if req.URL.Path == "/health" && (i == 1) != reversed.Load() {
					time.Sleep(150 * time.Millisecond)
				}
				fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n%s", name)
			}
		}))
		defer exit.Close()
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(exit.URL), 0600); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, config.Source{Name: name, Path: path})
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{
		Sources:        sources,
		HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, DynamicRanking: true, Targets: []config.HealthTarget{{URL: "http://example.test/health", Bytes: 1}}}},
		Pools:          []config.Pool{{Name: "p", Sources: []string{"a", "b"}, HealthProfile: "h", Strategy: "fastest"}},
		Policies:       []config.Policy{{Name: "r"}},
		Listeners:      []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}},
	}
	rt, err := startPortableRuntimeWithRecoveryInterval(context.Background(), cfg, PortableOptions{}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(12 * time.Second)
	for {
		snapshot, _ := rt.Snapshot("p")
		if snapshot.Complete && len(snapshot.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(20 * time.Millisecond)
	}
	open := func() (net.Conn, func() string) {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(deadline)
		fmt.Fprint(c, "CONNECT example.test:80 HTTP/1.1\r\nHost: example.test:80\r\n\r\n")
		reader := bufio.NewReader(c)
		resp, err := http.ReadResponse(reader, nil)
		if err != nil || resp.StatusCode != 200 {
			c.Close()
			t.Fatalf("CONNECT: %v %v", resp, err)
		}
		return c, func() string {
			fmt.Fprint(c, "GET /id HTTP/1.1\r\nHost: example.test\r\n\r\n")
			res, err := http.ReadResponse(reader, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			return string(body)
		}
	}
	original, identity := open()
	defer original.Close()
	if got := identity(); got != "a" {
		t.Fatalf("initial exit %q", got)
	}
	reversed.Store(true)
	for {
		time.Sleep(200 * time.Millisecond)
		c, id := open()
		got := id()
		c.Close()
		if got == "b" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new connections did not switch")
		}
	}
	if got := identity(); got != "a" {
		t.Fatalf("original tunnel changed exit to %q", got)
	}
}
