package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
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
