package watchdog_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
)

func TestProviderTransferValidatesContentRange(t *testing.T) {
	good := true
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=0-3" {
			t.Errorf("range = %q", r.Header.Get("Range"))
		}
		if good {
			w.Header().Set("Content-Range", "bytes 0-3/8")
		} else {
			w.Header().Set("Content-Range", "bytes 1-4/8")
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("data"))
	}))
	defer proxy.Close()
	c := watchdog.Config{Proxy: proxy.URL, Target: "http://fixture.invalid", Timeout: time.Second, MaxBody: 32, ExpectedStatus: 206, ExpectedBytes: 4, Range: "bytes=0-3"}
	if got := watchdog.Probe(context.Background(), c); got.Result != watchdog.Success {
		t.Fatal(got)
	}
	good = false
	if got := watchdog.Probe(context.Background(), c); got.Result == watchdog.Success {
		t.Fatal(got)
	}
}

func TestMetricsRequiresTokenAndExposesIndividualProviders(t *testing.T) {
	m := watchdog.NewMetrics("some sufficiently secret token")
	m.Record("alpha", watchdog.Snapshot{CompletedAt: time.Now(), Result: watchdog.Success, StatusCode: 200}, time.Second)
	m.Record("beta", watchdog.Snapshot{CompletedAt: time.Now(), Result: watchdog.Failed}, 2*time.Second)
	for _, tc := range []struct {
		token  string
		status int
	}{{"", 401}, {"wrong", 401}, {"some sufficiently secret token", 200}} {
		r := httptest.NewRequest("GET", "/metrics", nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		m.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("status %d", w.Code)
		}
		if tc.status == 200 {
			body := w.Body.String()
			for _, want := range []string{`hurdly_watchdog_up{provider="alpha"} 1`, `hurdly_watchdog_up{provider="beta"} 0`} {
				if !strings.Contains(body, want) {
					t.Fatalf("missing %s in %s", want, body)
				}
			}
		}
	}
}
