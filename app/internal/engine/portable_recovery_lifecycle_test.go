package engine

import (
	"bufio"
	"context"
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeAutomaticallyRecoversAndStops(t *testing.T) {
	var fail [2]atomic.Bool
	var sources []config.Source
	var ids []string
	for i := 0; i < 2; i++ {
		i := i
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e != nil {
				return
			}
			req.Body.Close()
			time.Sleep(50 * time.Millisecond)
			status := "200 OK"
			if fail[i].Load() {
				status = "503 Unavailable"
			}
			fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
		}))
		defer s.Close()
		path := filepath.Join(t.TempDir(), "source")
		if e := os.WriteFile(path, []byte(s.URL), 0600); e != nil {
			t.Fatal(e)
		}
		sources = append(sources, config.Source{Name: fmt.Sprint(i), Path: path})
		n, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(s.URL)}}, source.Options{})
		if e != nil {
			t.Fatal(e)
		}
		ids = append(ids, n[0].ID)
	}
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"0", "1"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, e := startPortableRuntimeWithRecoveryInterval(context.Background(), cfg, PortableOptions{}, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s, e := rt.Snapshot("p")
		if e != nil {
			t.Fatal(e)
		}
		if s.Complete && len(s.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
	fail[0].Store(true)
	deadline = time.Now().Add(5 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if len(s.Active) == 1 && s.Active[0].ID == ids[1] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("automatic recovery: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
	done := make(chan error, 1)
	go func() { done <- rt.Close() }()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not stop recovery")
	}
}

func TestRuntimeDirectReferenceResurveysAllFailedCandidates(t *testing.T) {
	var fail atomic.Bool
	var references atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		references.Add(1)
		time.Sleep(10 * time.Millisecond)
		_, _ = w.Write([]byte("x"))
	}))
	defer target.Close()
	var sources []config.Source
	for i := 0; i < 5; i++ {
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			_, _ = fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e != nil {
				return
			}
			req.Body.Close()
			time.Sleep(100 * time.Millisecond)
			status := "200 OK"
			if fail.Load() {
				status = "503 Unavailable"
			}
			_, _ = fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
		}))
		defer proxy.Close()
		path := filepath.Join(t.TempDir(), "source")
		if err := os.WriteFile(path, []byte(proxy.URL), 0600); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, config.Source{Name: fmt.Sprint(i), Path: path})
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 3, Successes: 2, DirectReference: true, Targets: []config.HealthTarget{{URL: target.URL, Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"0", "1", "2", "3", "4"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := startPortableRuntimeWithRecoveryInterval(context.Background(), cfg, PortableOptions{}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if s.Complete && len(s.Active) == 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("initial pool: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
	fail.Store(true)
	deadline = time.Now().Add(16 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if len(s.Active) == 0 {
			if references.Load() < 45 {
				t.Fatalf("only %d independent reference checks", references.Load())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("full recovery did not run: active=%d references=%d", len(s.Active), references.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	fail.Store(false)
	deadline = time.Now().Add(8 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if len(s.Active) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pool did not readmit recovered candidates")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
