package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
)

func TestWatchdogCommandFailureDoesNotExposeTarget(t *testing.T) {
	p := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer p.Close()
	var out, stderr bytes.Buffer
	code := runWatchdog(context.Background(), []string{"-proxy", p.URL, "-target", "http://fixture.invalid/private?token=hidden", "-status-file", filepath.Join(t.TempDir(), "status"), "-once"}, &out, &stderr)
	if code != 1 || !strings.Contains(out.String(), `"result":"rejected"`) || strings.Contains(out.String()+stderr.String(), "hidden") {
		t.Fatalf("code=%d output=%s error=%s", code, out.String(), stderr.String())
	}
}

func TestWatchdogUsesPrivateProxyCredentials(t *testing.T) {
	p := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != "Basic dXNlcjpwYXNz" {
			w.WriteHeader(407)
			return
		}
		w.Write([]byte("ok"))
	}))
	defer p.Close()
	file := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(file, []byte(`{"username":"user","password":"pass"}`), 0600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	code := runWatchdog(context.Background(), []string{"-proxy", p.URL, "-proxy-auth-file", file, "-target", "http://fixture.invalid", "-status-file", filepath.Join(t.TempDir(), "status"), "-once"}, &out, &stderr)
	if code != 0 || strings.Contains(out.String()+stderr.String(), "pass") {
		t.Fatalf("code=%d output=%s error=%s", code, out.String(), stderr.String())
	}
}

func TestWatchdogExpectedTransferLength(t *testing.T) {
	p := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("proxy page")) }))
	defer p.Close()
	var out, stderr bytes.Buffer
	code := runWatchdog(context.Background(), []string{"-proxy", p.URL, "-target", "http://fixture.invalid", "-status-file", filepath.Join(t.TempDir(), "status"), "-expected-bytes", "2", "-once"}, &out, &stderr)
	if code != 1 || !strings.Contains(out.String(), `"result":"failed"`) {
		t.Fatalf("code=%d output=%s error=%s", code, out.String(), stderr.String())
	}
}

func TestWatchdogThroughHurdlyListener(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("fixture")) }))
	defer target.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	l.Close()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	data := fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":"direct"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, address)
	if err = os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	var out, stderr bytes.Buffer
	code := runWatchdog(context.Background(), []string{"-proxy", "http://" + address, "-target", target.URL + "/secret?token=hidden", "-status-file", filepath.Join(dir, "status"), "-expected-bytes", "7", "-once"}, &out, &stderr)
	if code != 0 || !strings.Contains(out.String(), `"result":"success"`) || strings.Contains(out.String()+stderr.String(), "hidden") {
		t.Fatalf("code=%d output=%s error=%s", code, out.String(), stderr.String())
	}
}

// A client-facing forwarder can fail independently of the gateway and its upstream health.
func TestWatchdogDetectsListenerFailureWhilePoolReady(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		reader := bufio.NewReader(b)
		for {
			req, err := http.ReadRequest(reader)
			if err != nil {
				return
			}
			req.Body.Close()
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
		}
	}))
	defer upstream.Close()
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "source")
	if err := os.WriteFile(sourcePath, []byte(upstream.URL), 0600); err != nil {
		t.Fatal(err)
	}
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gateway := free.Addr().String()
	free.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: sourcePath}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://fixture.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: gateway, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}, Authentication: true, Users: []config.User{{Username: "fixture-user", Password: "fixture-pass"}}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, err := rt.Snapshot("p")
		if err != nil {
			t.Fatal(err)
		}
		if snap.Complete && snap.State == pool.Ready && len(snap.Active) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pool did not qualify: %+v", snap)
		}
		time.Sleep(10 * time.Millisecond)
	}
	front, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer front.Close()
	var broken atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			client, err := front.Accept()
			if err != nil {
				return
			}
			if broken.Load() {
				client.Close()
				continue
			}
			go func() {
				defer client.Close()
				dest, err := net.Dial("tcp", gateway)
				if err != nil {
					return
				}
				defer dest.Close()
				go io.Copy(dest, client)
				io.Copy(client, dest)
			}()
		}
	}()
	defer func() { front.Close(); <-done }()
	status := filepath.Join(dir, "watchdog.json")
	auth := filepath.Join(dir, "auth.json")
	if err := os.WriteFile(auth, []byte(`{"username":"fixture-user","password":"fixture-pass"}`), 0600); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(dir, "hurdly")
	if output, err := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, output)
	}
	run := func(proxy string) (int, string) {
		cmd := exec.Command(binary, "watchdog", "-proxy", "http://"+proxy, "-proxy-auth-file", auth, "-target", "http://fixture.test/data?token=hidden", "-status-file", status, "-expected-bytes", "1", "-timeout", "1s", "-once")
		out, err := cmd.CombinedOutput()
		code := 0
		if err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				code = exit.ExitCode()
			} else {
				t.Fatal(err)
			}
		}
		if strings.Contains(string(out), "hidden") || strings.Contains(string(out), "fixture-pass") {
			t.Fatal("sensitive value leaked")
		}
		return code, string(out)
	}
	if code, out := run(front.Addr().String()); code != 0 {
		t.Fatalf("initial transfer %d %s", code, out)
	}
	before, err := rt.Snapshot("p")
	if err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	if code, out := run(front.Addr().String()); code != 1 || !strings.Contains(out, `"result":"failed"`) {
		t.Fatalf("broken listener %d %s", code, out)
	}
	snapshot, state := watchdog.ReadStatus(status, time.Now(), time.Minute)
	if state != watchdog.Fresh || snapshot.Result != watchdog.Failed {
		t.Fatalf("status %+v %s", snapshot, state)
	}
	_, state = watchdog.ReadStatus(status, snapshot.CompletedAt.Add(2*time.Minute), time.Minute)
	if state != watchdog.Stale {
		t.Fatal(state)
	}
	if err := rt.Resurvey(context.Background(), "p"); err != nil {
		t.Fatalf("resurvey: %v", err)
	}
	snap, err := rt.Snapshot("p")
	if err != nil || !snap.Complete || snap.State != pool.Ready || snap.Generation <= before.Generation || len(snap.Active) == 0 {
		t.Fatalf("pool no longer ready: %+v %v", snap, err)
	}
	if code, out := run(gateway); code != 0 {
		t.Fatalf("gateway transfer %d %s", code, out)
	}
}

func TestWatchdogProviderChecksAndAuthenticatedMetrics(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host == "slow.invalid" {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if r.Header.Get("Range") != "bytes=0-3" {
			t.Error("missing range")
		}
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("data"))
	}))
	defer proxy.Close()
	dir := t.TempDir()
	providers := filepath.Join(dir, "providers.json")
	if err := os.WriteFile(providers, []byte(`[{"name":"good","target":"http://good.invalid/path?secret=hidden","expected_status":206,"expected_bytes":4,"range":"bytes=0-3"},{"name":"bad","target":"http://slow.invalid","expected_status":200,"expected_bytes":4}]`), 0600); err != nil {
		t.Fatal(err)
	}
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("0123456789abcdef0123456789abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	var out, stderr bytes.Buffer
	go func() {
		done <- runWatchdog(ctx, []string{"-proxy", proxy.URL, "-providers-file", providers, "-status-file", filepath.Join(dir, "status"), "-metrics-listen", addr, "-metrics-token-file", token, "-interval", "1h"}, &out, &stderr)
	}()
	client := http.Client{Timeout: time.Second}
	var body string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest("GET", "http://"+addr+"/metrics", nil)
		req.Header.Set("Authorization", "Bearer 0123456789abcdef0123456789abcdef")
		resp, err := client.Do(req)
		if err == nil {
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			body = string(data)
			if strings.Contains(body, `hurdly_watchdog_up{provider="bad"} 0`) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(body, `hurdly_watchdog_up{provider="good"} 1`) || strings.Contains(body, "hidden") {
		cancel()
		<-done
		t.Fatalf("bad metrics %s stderr %s", body, stderr.String())
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d %s", code, stderr.String())
	}
	if strings.Contains(out.String(), "hidden") || !strings.Contains(out.String(), `"result":"success"`) {
		t.Fatalf("output %s", out.String())
	}
}

func TestWatchdogMetricsUnixSocketPreservesExistingPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix sockets unavailable")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "metrics.sock")
	if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("0123456789abcdef0123456789abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	code := runWatchdog(context.Background(), []string{"-proxy", "http://127.0.0.1:1", "-target", "http://fixture.invalid", "-status-file", filepath.Join(dir, "status"), "-metrics-socket", path, "-metrics-token-file", token}, &out, &stderr)
	content, err := os.ReadFile(path)
	if code == 0 || err != nil || string(content) != "existing" || strings.Contains(stderr.String(), "flag provided but not defined") {
		t.Fatalf("exit %d content %q err %v", code, content, err)
	}
}

func TestWatchdogMetricsUnixSocket(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix sockets unavailable")
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer proxy.Close()
	dir := t.TempDir()
	path := filepath.Join(dir, "m.sock")
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("0123456789abcdef0123456789abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	var out, stderr bytes.Buffer
	go func() {
		done <- runWatchdog(ctx, []string{"-proxy", proxy.URL, "-target", "http://example.invalid", "-status-file", filepath.Join(dir, "status"), "-metrics-socket", path, "-metrics-token-file", token, "-interval", "1h"}, &out, &stderr)
	}()
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: time.Second}
	var body string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest("GET", "http://unix/metrics", nil)
		req.Header.Set("Authorization", "Bearer 0123456789abcdef0123456789abcdef")
		resp, err := client.Do(req)
		if err == nil {
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			body = string(data)
			if strings.Contains(body, `hurdly_watchdog_up{provider="default"} 1`) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	info, err := os.Stat(path)
	cancel()
	code := <-done
	if err != nil || info.Mode().Perm() != 0600 || !strings.Contains(body, `hurdly_watchdog_up{provider="default"} 1`) || code != 0 {
		t.Fatalf("info %v error %v metrics %q code %d stderr %s", info, err, body, code, stderr.String())
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("socket not removed: %v", err)
	}
}

func TestWatchdogMetricsDoesNotReplaceExistingUnixListener(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix sockets unavailable")
	}
	dir, err := os.MkdirTemp("/tmp", "wd-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "existing.sock")
	original, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	listener, _, err := watchdogMetricsListener("", path)
	if err == nil {
		listener.Close()
		t.Fatal("replaced existing listener")
	}
	connection, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		t.Fatalf("existing listener unavailable: %v", err)
	}
	connection.Close()
}

func TestWatchdogRejectsMalformedProviders(t *testing.T) {
	for _, data := range []string{`[{"target":"http://example.invalid","expected_status":200,"expected_bytes":1}]`, `[{"name":"a","target":"http://example.invalid","expected_status":200}]`, `[{"name":"a","target":"http://example.invalid","expected_status":200,"expected_bytes":1,"unknown":true}]`, `[{"name":"a","target":"http://example.invalid","expected_status":200,"expected_bytes":1}] {}`} {
		dir := t.TempDir()
		path := filepath.Join(dir, "providers")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		if code := runWatchdog(context.Background(), []string{"-proxy", "http://127.0.0.1:1", "-providers-file", path, "-status-file", filepath.Join(dir, "status"), "-once"}, &out, &stderr); code != 2 {
			t.Fatalf("input %s: code %d, stderr %s", data, code, stderr.String())
		}
	}
}
