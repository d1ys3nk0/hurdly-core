package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
