package engine

import (
	"bufio"
	"context"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/source"
)

func TestSourceSnapshotRestoresAfterFetchFailure(t *testing.T) {
	available := true
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !available {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"outbounds":[{"type":"socks","server":"127.0.0.1","server_port":1080}]}`))
	}))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(dir, "source")
	if err := os.WriteFile(input, []byte(server.URL), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := []config.Source{{Name: "one", Path: input}}
	path := filepath.Join(dir, "state")
	nodes, failures := loadSourceSnapshot(context.Background(), cfg, path, source.Options{Roots: roots})
	if failures != 0 || len(nodes) != 1 {
		t.Fatalf("initial: %d nodes, %d failures", len(nodes), failures)
	}
	available = false
	nodes, failures = loadSourceSnapshot(context.Background(), cfg, path, source.Options{Roots: roots})
	if failures != 1 || len(nodes) != 1 {
		t.Fatalf("restart: %d nodes, %d failures", len(nodes), failures)
	}
}

func TestRuntimeRequalifiesRestoredSnapshot(t *testing.T) {
	var healthy atomic.Bool
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
		status := "503 Unavailable"
		if healthy.Load() {
			status = "200 OK"
		}
		fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx", status)
	}))
	defer exit.Close()
	subscription := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, exit.URL) }))
	roots := x509.NewCertPool()
	roots.AddCert(subscription.Certificate())
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(dir, "source")
	if err := os.WriteFile(input, []byte(subscription.URL), 0600); err != nil {
		t.Fatal(err)
	}
	sources := []config.Source{{Name: "s", Path: input}}
	state := filepath.Join(dir, "state")
	nodes, failures := loadSourceSnapshot(context.Background(), sources, state, source.Options{Roots: roots})
	if failures != 0 || len(nodes) != 1 {
		t.Fatalf("seed: %d nodes, %d failures", len(nodes), failures)
	}
	subscription.Close()
	t.Setenv("HURDLY_SOURCE_STATE_FILE", state)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	for _, wantActive := range []bool{false, true} {
		healthy.Store(wantActive)
		rt, err := StartPortableRuntime(context.Background(), cfg, PortableOptions{})
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			snap, err := rt.Snapshot("p")
			if err != nil {
				t.Fatal(err)
			}
			if snap.Complete {
				if (len(snap.Active) > 0) != wantActive {
					t.Fatalf("restored qualification: %+v", snap)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("qualification timed out")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if rt.SourceFailures() != 1 {
			t.Fatal("source failure not reported")
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
