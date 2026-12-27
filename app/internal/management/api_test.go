package management_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
)

type backend struct{}

func (backend) Metrics(context.Context) (any, error) { return struct{}{}, nil }

func (backend) Snapshot(context.Context) (management.Snapshot, error) {
	return management.Snapshot{Running: true, Pools: []management.Pool{{Name: "test", Ready: true}}}, nil
}
func (backend) Select(context.Context, management.Selection) error {
	return errors.New("secret backend detail")
}
func (backend) Resurvey(context.Context, string) error { return management.ErrUnavailable }
func (backend) Diagnose(context.Context, management.DiagnosticRequest) (management.Diagnostic, error) {
	return management.Diagnostic{Route: "direct"}, nil
}
func (backend) Reload(context.Context) error { return nil }

func TestLocalControlsAndEvents(t *testing.T) {
	hub, _ := management.NewHub(2, 2)
	handler, err := management.Handler("fixture-token", backend{}, hub)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := management.Listen("")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })
	addr := listener.Addr().String()
	client, err := management.NewClient(addr, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	bad, _ := management.NewClient(addr, "wrong")
	response, err := bad.Do(context.Background(), "GET", "/v1/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatal(response.Status)
	}
	response, err = client.Do(context.Background(), "POST", "/v1/select", strings.NewReader(`{"pool":"test","server":"s"}`))
	if err != nil {
		t.Fatal(err)
	}
	var body strings.Builder
	_, _ = io.Copy(&body, response.Body)
	response.Body.Close()
	if response.StatusCode != 500 || strings.Contains(body.String(), "secret") {
		t.Fatal(response.Status, body.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	response, err = client.Do(ctx, "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(response.Body)
	var event management.Event
	if err = decoder.Decode(&event); err != nil || event.Type != "snapshot" || !event.Snapshot.Running {
		t.Fatalf("snapshot: %+v %v", event, err)
	}
	hub.Publish()
	if err = decoder.Decode(&event); err != nil || event.Sequence != 1 || event.Type != "update" {
		t.Fatalf("event: %+v %v", event, err)
	}
	cancel()
	response.Body.Close()
	response, err = client.Do(context.Background(), "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if err = json.NewDecoder(response.Body).Decode(&event); err != nil || event.Type != "snapshot" || event.Sequence != 1 || !event.Snapshot.Running {
		t.Fatalf("reconnect: %+v %v", event, err)
	}
}
func TestRejectNonLoopback(t *testing.T) {
	for _, address := range []string{"0.0.0.0:0", "localhost:0", "192.0.2.1:0"} {
		if l, err := management.Listen(address); err == nil {
			l.Close()
			t.Fatalf("accepted %s", address)
		}
		if _, err := management.NewClient(address, "token"); err == nil {
			t.Fatalf("accepted %s", address)
		}
	}
}

func TestLimitsAndUnavailable(t *testing.T) {
	hub, _ := management.NewHub(1, 1)
	handler, _ := management.Handler("token", backend{}, hub)
	listener, err := management.Listen("")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })
	client, _ := management.NewClient(listener.Addr().String(), "token")
	stream, err := client.Do(context.Background(), "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	second, err := client.Do(context.Background(), "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	second.Body.Close()
	if second.StatusCode != http.StatusServiceUnavailable {
		t.Fatal(second.Status)
	}
	res, err := client.Do(context.Background(), "POST", "/v1/resurvey", strings.NewReader(`{"pool":"p"}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotImplemented {
		t.Fatal(res.Status)
	}
	res, err = client.Do(context.Background(), "POST", "/v1/select", strings.NewReader(`{"pool":"p","unknown":true}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Fatal(res.Status)
	}
	if err := (management.Hook{Executable: "relative", Timeout: time.Second}).Run(context.Background()); err == nil {
		t.Fatal("relative hook accepted")
	}
	if err := (management.Hook{Executable: "/bin/true", Timeout: 2 * time.Minute}).Run(context.Background()); err == nil {
		t.Fatal("unbounded hook accepted")
	}
}

type blockedWriter struct {
	header   http.Header
	started  chan struct{}
	deadline time.Time
}

func (w *blockedWriter) Header() http.Header                       { return w.header }
func (w *blockedWriter) WriteHeader(int)                           {}
func (w *blockedWriter) SetWriteDeadline(deadline time.Time) error { w.deadline = deadline; return nil }
func (w *blockedWriter) Write([]byte) (int, error) {
	close(w.started)
	time.Sleep(time.Until(w.deadline))
	return 0, errors.New("write deadline")
}
func (w *blockedWriter) Flush() {}
func TestSlowSubscriberRetainsSlotUntilHandlerExits(t *testing.T) {
	hub, _ := management.NewHub(1, 1)
	handler, _ := management.Handler("token", backend{}, hub)
	w := &blockedWriter{header: make(http.Header), started: make(chan struct{})}
	request := httptest.NewRequest("GET", "http://127.0.0.1/v1/events", nil)
	request.Header.Set("Authorization", "Bearer token")
	done := make(chan struct{})
	go func() { handler.ServeHTTP(w, request); close(done) }()
	<-w.started
	hub.Publish()
	hub.Publish()
	check := func() int {
		r := httptest.NewRequest("GET", "http://127.0.0.1/v1/events", nil)
		r.Header.Set("Authorization", "Bearer token")
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, r)
		return out.Code
	}
	if code := check(); code != http.StatusServiceUnavailable {
		t.Fatalf("slot released early: %d", code)
	}
	select {
	case <-done:
	case <-time.After(7 * time.Second):
		t.Fatal("blocked write did not expire")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("GET", "http://127.0.0.1/v1/events", nil).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer token")
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, r)
	if out.Code == http.StatusServiceUnavailable {
		t.Fatal("slot not released")
	}
}

func TestEventStreamSurvivesIdleWriteDeadline(t *testing.T) {
	hub, _ := management.NewHub(1, 1)
	handler, _ := management.Handler("token", backend{}, hub)
	listener, err := management.Listen("")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go server.Serve(listener)
	defer server.Close()
	client, _ := management.NewClient(listener.Addr().String(), "token")
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	response, err := client.Do(ctx, "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	decoder := json.NewDecoder(response.Body)
	var event management.Event
	if err = decoder.Decode(&event); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5500 * time.Millisecond)
	hub.Publish()
	if err = decoder.Decode(&event); err != nil || event.Type != "update" {
		t.Fatalf("idle update: %+v %v", event, err)
	}
}

func TestEventsCredentialScope(t *testing.T) {
	hub, _ := management.NewHub(2, 2)
	if _, err := management.HandlerWithEvents("control", "control", backend{}, hub); err == nil {
		t.Fatal("same token accepted")
	}
	handler, err := management.HandlerWithEvents("control", "events", backend{}, hub)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := management.Listen("")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go server.Serve(listener)
	defer server.Close()
	client, _ := management.NewClient(listener.Addr().String(), "events")
	for _, tc := range []struct{ method, path string }{{"GET", "/v1/status"}, {"POST", "/v1/reload"}, {"POST", "/v1/events"}} {
		res, err := client.Do(context.Background(), tc.method, tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatal(tc, res.Status)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res, err := client.Do(ctx, "GET", "/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var event management.Event
	if err = json.NewDecoder(res.Body).Decode(&event); err != nil || event.Type != "snapshot" {
		t.Fatal(event, err)
	}
}

func TestMetricsRequiresControlToken(t *testing.T) {
	hub, _ := management.NewHub(1, 1)
	handler, err := management.HandlerWithEvents("control", "events", backend{}, hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		token string
		want  int
	}{{"", 401}, {"events", 401}, {"control", 200}} {
		req := httptest.NewRequest("GET", "/v1/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("token %q: got %d want %d", tc.token, rec.Code, tc.want)
		}
	}
}

type progressBackend struct {
	backend
	live bool
}

func (b progressBackend) RecoveryLive() bool { return b.live }

func TestRecoveryLiveness(t *testing.T) {
	for _, test := range []struct {
		live  bool
		token string
		want  int
	}{
		{true, "control", http.StatusOK},
		{false, "control", http.StatusServiceUnavailable},
		{true, "events", http.StatusUnauthorized},
		{false, "", http.StatusUnauthorized},
	} {
		hub, _ := management.NewHub(1, 1)
		h, err := management.HandlerWithEvents("control", "events", progressBackend{live: test.live}, hub)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/v1/live", nil)
		req.Header.Set("Authorization", "Bearer "+test.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != test.want {
			t.Errorf("live=%t, token=%q: got %d, want %d", test.live, test.token, w.Code, test.want)
		}
	}
}
