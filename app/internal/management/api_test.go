package management_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/management"
)

type backend struct{}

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
