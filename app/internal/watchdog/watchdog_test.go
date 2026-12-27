package watchdog_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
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

func TestReadStatusRejectsUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "status")
	valid := []byte(`{"completed_at":"2026-01-01T00:00:00Z","result":"success"}`)
	for _, tc := range []struct {
		name string
		data []byte
		mode os.FileMode
	}{{"public", valid, 0644}, {"oversize", append(append([]byte{}, valid...), bytes.Repeat([]byte(" "), 4096)...), 0600}, {"trailing", append(append([]byte{}, valid...), []byte(` {}`)...), 0600}} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			_, state := watchdog.ReadStatus(path, time.Now(), time.Hour)
			if state != watchdog.Absent {
				t.Fatalf("got %s", state)
			}
		})
	}
}

func TestReadStatusRejectsLinksAndFIFOAndFuture(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "status")
	future := watchdog.Snapshot{CompletedAt: time.Now().Add(time.Hour), Result: watchdog.Success}
	if err := watchdog.WriteStatus(path, future); err != nil {
		t.Fatal(err)
	}
	if _, state := watchdog.ReadStatus(path, time.Now(), time.Minute); state != watchdog.Stale {
		t.Fatalf("future: %s", state)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err == nil {
		if _, state := watchdog.ReadStatus(link, time.Now(), time.Minute); state != watchdog.Absent {
			t.Fatalf("link: %s", state)
		}
	}
	if runtime.GOOS == "windows" {
		return
	}
	fifo := filepath.Join(dir, "fifo")
	if err := exec.Command("mkfifo", fifo).Run(); err != nil {
		t.Skipf("mkfifo unavailable: %v", err)
	}
	done := make(chan watchdog.State, 1)
	go func() { _, state := watchdog.ReadStatus(fifo, time.Now(), time.Minute); done <- state }()
	select {
	case state := <-done:
		if state != watchdog.Absent {
			t.Fatalf("fifo: %s", state)
		}
	case <-time.After(time.Second):
		t.Fatal("FIFO read blocked")
	}
}
