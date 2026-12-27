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
	"github.com/d1ys3nk0/hurdly-core/app/internal/recovery"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestPortableStreamsSurvivePartialRecovery(t *testing.T) {
	var fail [7]atomic.Bool
	sources := make([]config.Source, 7)
	ids := make([]string, 7)
	for i := range sources {
		i := i
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			reader := bufio.NewReader(b)
			for {
				req, e := http.ReadRequest(reader)
				if e != nil {
					return
				}
				req.Body.Close()
				status := "200 OK"
				body := fmt.Sprint(i)
				if req.URL.Path == "/health" {
					time.Sleep(30 * time.Millisecond)
					body = "x"
					if fail[i].Load() {
						status = "503 Unavailable"
					}
				}
				fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body)
			}
		}))
		defer srv.Close()
		path := filepath.Join(t.TempDir(), "source")
		if e := os.WriteFile(path, []byte(srv.URL), 0600); e != nil {
			t.Fatal(e)
		}
		sources[i] = config.Source{Name: fmt.Sprint(i), Path: path}
		n, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(srv.URL)}}, source.Options{})
		if e != nil {
			t.Fatal(e)
		}
		ids[i] = n[0].ID
	}
	next := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	a, b := next(), next()
	for a == b {
		b = next()
	}
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "a", Sources: []string{"0", "1", "2", "3", "4", "5"}, HealthProfile: "h"}, {Name: "b", Sources: []string{"6"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: a, Pool: "a", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}, {Name: "b", Type: "http", Listen: b, Pool: "b", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, e := StartPortableRuntime(context.Background(), cfg, PortableOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	beforeA, e := rt.Snapshot("a")
	if e != nil {
		t.Fatal(e)
	}
	beforeB, e := rt.Snapshot("b")
	if e != nil {
		t.Fatal(e)
	}
	for !beforeA.Complete || !beforeB.Complete || len(beforeA.Active) != 5 || len(beforeA.Reserve) != 1 || len(beforeB.Active) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(10 * time.Millisecond)
		beforeA, e = rt.Snapshot("a")
		if e != nil {
			t.Fatal(e)
		}
		beforeB, e = rt.Snapshot("b")
		if e != nil {
			t.Fatal(e)
		}
	}
	// Wait for the startup survey to release its mutation guard.
	rt.surveys.Wait()
	rt.mu.RLock()
	rp := rt.pools["a"]
	rt.mu.RUnlock()
	tunnel := func(addr string) (net.Conn, *bufio.Reader) {
		c, e := net.Dial("tcp", addr)
		if e != nil {
			t.Fatal(e)
		}
		c.SetDeadline(time.Now().Add(10 * time.Second))
		fmt.Fprint(c, "CONNECT fixture.test:80 HTTP/1.1\r\nHost: fixture.test:80\r\n\r\n")
		r := bufio.NewReader(c)
		resp, e := http.ReadResponse(r, &http.Request{Method: "CONNECT"})
		if e != nil || resp.StatusCode != 200 {
			t.Fatalf("CONNECT: %v %v", resp, e)
		}
		return c, r
	}
	read := func(c net.Conn, r *bufio.Reader) string {
		fmt.Fprint(c, "GET /data HTTP/1.1\r\nHost: fixture.test\r\n\r\n")
		resp, e := http.ReadResponse(r, &http.Request{Method: "GET"})
		if e != nil {
			t.Fatal(e)
		}
		v, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		if e != nil {
			t.Fatal(e)
		}
		return string(v)
	}
	ca, ra := tunnel(a)
	defer ca.Close()
	cb, rb := tunnel(b)
	defer cb.Close()
	firstA, firstB := read(ca, ra), read(cb, rb)
	lost := beforeA.Active[1].ID
	for i, id := range ids {
		if id == lost {
			fail[i].Store(true)
		}
	}
	result, e := recovery.Recheck(context.Background(), rp.pool, rp.cfg, rp.candidates, recovery.Reference{})
	if e != nil {
		t.Fatal(e)
	}
	after := rp.pool.Snapshot()
	if len(result.Lost) != 1 || result.Lost[0] != lost || len(after.Active) != 5 || len(after.Reserve) != 0 {
		t.Fatalf("recovery %+v %+v", result, after)
	}
	if read(ca, ra) != firstA || read(cb, rb) != firstB {
		t.Fatal("existing stream interrupted or retargeted")
	}
	afterB, e := rt.Snapshot("b")
	if e != nil {
		t.Fatal(e)
	}
	if afterB.Active[0].ID != beforeB.Active[0].ID {
		t.Fatal("other pool changed")
	}
}
