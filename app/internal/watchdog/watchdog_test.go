package watchdog_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/watchdog"
)

func TestProbeThroughListenerAndStatus(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host != "fixture.invalid" {
			t.Errorf("request did not use proxy: %s", r.URL.Host)
		}
		w.Write([]byte("ok"))
	}))
	defer proxy.Close()
	cfg := watchdog.Config{Proxy: proxy.URL, Target: "http://fixture.invalid/test", Timeout: time.Second, MaxBody: 32, ExpectedStatus: 200}
	got := watchdog.Probe(context.Background(), cfg)
	if got.Result != watchdog.Success {
		t.Fatalf("result = %+v", got)
	}
	path := filepath.Join(t.TempDir(), "status.json")
	if err := watchdog.WriteStatus(path, got); err != nil {
		t.Fatal(err)
	}
	_, state := watchdog.ReadStatus(path, got.CompletedAt, time.Minute)
	if state != watchdog.Fresh {
		t.Fatalf("state = %s", state)
	}
	_, state = watchdog.ReadStatus(path, got.CompletedAt.Add(2*time.Minute), time.Minute)
	if state != watchdog.Stale {
		t.Fatalf("state = %s", state)
	}
}

func TestProbeFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		timeout time.Duration
		want    watchdog.Result
	}{
		{"rejection", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }, time.Second, watchdog.Rejected},
		{"timeout", func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, 30 * time.Millisecond, watchdog.Timeout},
		{"oversize", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("too large")) }, time.Second, watchdog.Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := httptest.NewServer(tc.handler)
			defer p.Close()
			got := watchdog.Probe(context.Background(), watchdog.Config{Proxy: p.URL, Target: "http://fixture.invalid", Timeout: tc.timeout, MaxBody: 2, ExpectedStatus: 200})
			if got.Result != tc.want {
				t.Fatalf("got %+v, want %s", got, tc.want)
			}
		})
	}
	_, state := watchdog.ReadStatus(filepath.Join(t.TempDir(), "missing"), time.Now(), time.Minute)
	if state != watchdog.Absent {
		t.Fatal(state)
	}
}
