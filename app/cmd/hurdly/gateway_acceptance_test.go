package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestPortableGatewayClients exercises the executable with a qualified synthetic
// HTTP exit. Child processes give ProxyFromEnvironment a fresh environment.
func TestPortableGatewayClients(t *testing.T) {
	if os.Getenv("HURDLY_ACCEPTANCE_CLIENT") == "1" {
		acceptanceClient(t)
		return
	}
	var active, peak atomic.Int32
	gate := make(chan struct{})
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT required", 405)
			return
		}
		c, b, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(b, "HTTP/1.1 200 Connection Established\r\n\r\n")
		b.Flush()
		req, err := http.ReadRequest(bufio.NewReader(c))
		if err != nil {
			return
		}
		defer req.Body.Close()
		io.Copy(io.Discard, req.Body)
		response := "proxy-marker"
		if req.URL.Path == "/health" {
			response = "x"
		}
		if req.URL.Path == "/load" {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			if n == 8 {
				close(gate)
			}
			select {
			case <-gate:
			case <-time.After(5 * time.Second):
				return
			}
		}
		fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(response), response)
	}))
	defer exit.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "direct-origin") }))
	defer origin.Close()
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
	cfg := fmt.Sprintf(`{"sources":[{"name":"s","path":%q}],"health_profiles":[{"name":"h","rounds":1,"successes":1,"targets":[{"url":"http://fixture.test/health","bytes":1}]}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"http","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, source, addr)
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(dir, "hurdly")
	if out, err := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	gateway := exec.Command(binary, "run", configPath)
	gateway.Env = []string{"PATH="}
	if err := gateway.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if gateway.ProcessState == nil {
			gateway.Process.Kill()
			gateway.Wait()
		}
	}()
	client := func(noProxy string) error {
		cmd := exec.Command(os.Args[0], "-test.run=^TestPortableGatewayClients$", "-test.timeout=20s")
		cmd.Env = []string{"HURDLY_ACCEPTANCE_CLIENT=1", "HTTP_PROXY=http://" + addr, "HTTPS_PROXY=http://" + addr, "NO_PROXY=" + noProxy, "ACCEPTANCE_ORIGIN=" + strings.TrimPrefix(origin.URL, "http://")}
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%w: %s", err, out)
		}
		return nil
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		err = client("")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("qualified proxy: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := client("fixture.test"); err != nil {
		t.Fatalf("bypass: %v", err)
	}
	if peak.Load() != 8 {
		t.Fatalf("peak concurrent streams = %d, want 8", peak.Load())
	}
	if err := gateway.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := gateway.Wait(); err != nil {
		t.Fatalf("stop: %v", err)
	}
}

func acceptanceClient(t *testing.T) {
	origin := os.Getenv("ACCEPTANCE_ORIGIN")
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if strings.HasPrefix(address, "fixture.test:") {
			address = origin
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 8 * time.Second}
	want := "proxy-marker"
	if os.Getenv("NO_PROXY") != "" {
		want = "direct-origin"
	}
	request := func(method, path string) error {
		var body io.Reader
		if method == http.MethodPost {
			body = strings.NewReader(`{"model":"synthetic"}`)
		}
		req, err := http.NewRequest(method, "http://fixture.test/"+path, body)
		if err != nil {
			return err
		}
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil {
			return err
		}
		if res.StatusCode != 200 || string(data) != want {
			return fmt.Errorf("%s %s: status=%d body=%q", method, path, res.StatusCode, data)
		}
		return nil
	}
	for _, c := range []struct{ method, path string }{{"GET", "apt-cache"}, {"POST", "litellm"}, {"POST", "mag"}} {
		if err := request(c.method, c.path); err != nil {
			t.Fatal(err)
		}
	}
	if want == "proxy-marker" {
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); errs <- request("GET", "load") }()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}
