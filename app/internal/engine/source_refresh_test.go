package engine

import (
	"bufio"
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/d1ys3nk0/hurdly-core/app/internal/sourcestate"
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
	nodes, failures := seedSourceSnapshot(context.Background(), cfg, path, source.Options{Roots: roots})
	if failures != 0 || len(nodes) != 1 {
		t.Fatalf("initial: %d nodes, %d failures", len(nodes), failures)
	}
	available = false
	nodes, failures = seedSourceSnapshot(context.Background(), cfg, path, source.Options{Roots: roots})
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
	nodes, failures := seedSourceSnapshot(context.Background(), sources, state, source.Options{Roots: roots})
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
		if !rt.SourceLastSuccess().IsZero() {
			t.Fatal("cached inventory reported as fresh")
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRefreshSourcesReplacesOnlyQualifiedMembership(t *testing.T) {
	makeExit := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
		}))
	}
	first, second := makeExit(), makeExit()
	defer first.Close()
	defer second.Close()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source")
	if err := os.WriteFile(path, []byte(first.URL), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{SourceRefreshIntervalSeconds: 1, Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "manual"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := StartPortableRuntime(context.Background(), cfg, PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, _ := rt.Snapshot("p")
		if snap.Complete && len(snap.Active) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial qualification")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var initial time.Time
	for initial.IsZero() {
		initial = rt.SourceLastSuccess()
		if time.Now().After(deadline) {
			t.Fatal("initial source success not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "s", Data: []byte(second.URL)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	previous, _ := rt.Snapshot("p")
	if err := rt.Pin(context.Background(), "p", previous.Active[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("not a supported source"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for rt.SourceFailures() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rt.SourceFailures() == 0 {
		t.Fatal("scheduled failed refresh not reported")
	}
	if !rt.SourceLastSuccess().Equal(initial) {
		t.Fatal("failed refresh changed source success time")
	}
	afterFailure, _ := rt.Snapshot("p")
	if len(afterFailure.Active) != 1 || afterFailure.Active[0].ID != previous.Active[0].ID {
		t.Fatal("source failure replaced working generation")
	}
	if err := os.WriteFile(path, []byte("http://127.0.0.1:1"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := rt.RefreshSources(context.Background()); err == nil {
		t.Fatal("unhealthy replacement accepted")
	}
	afterFailure, _ = rt.Snapshot("p")
	if len(afterFailure.Active) != 1 || afterFailure.Active[0].ID != previous.Active[0].ID {
		t.Fatal("qualification failure replaced working generation")
	}
	if err := os.WriteFile(path, []byte(second.URL), 0600); err != nil {
		t.Fatal(err)
	}
	if err := rt.RefreshSources(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rt.SourceFailures() != 0 {
		t.Fatal("successful refresh did not clear failure")
	}
	if !rt.SourceLastSuccess().After(initial) {
		t.Fatal("successful refresh did not advance timestamp")
	}
	snap, _ := rt.Snapshot("p")
	if len(snap.Active) != 1 || snap.Active[0].ID != nodes[0].ID {
		t.Fatalf("new membership not active: %+v", snap)
	}
	if rt.ManualPin("p") != previous.Active[0].ID {
		t.Fatal("removed pin was not retained")
	}
	rt.registry.mu.RLock()
	_, err = rt.registry.values["p"].Select()
	rt.registry.mu.RUnlock()
	if err == nil {
		t.Fatal("removed pin redirected to replacement")
	}
}

func TestRefreshDrainsHeldTCPFlow(t *testing.T) {
	makeExit := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			c, b, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			line, err := b.ReadString('\n')
			if err != nil {
				return
			}
			if strings.HasPrefix(line, "GET ") {
				for {
					h, err := b.ReadString('\n')
					if err != nil || h == "\r\n" {
						break
					}
				}
				fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
				return
			}
			fmt.Fprint(c, line)
			_, _ = io.Copy(c, b)
		}))
	}
	first, second := makeExit(), makeExit()
	defer first.Close()
	defer second.Close()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source")
	if err := os.WriteFile(path, []byte(first.URL), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 8)
	rt, err := StartPortableRuntime(context.Background(), cfg, PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	rt.drainTimeout = 500 * time.Millisecond
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, _ := rt.Snapshot("p")
		if snap.Complete && len(snap.Active) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial qualification")
		}
		time.Sleep(10 * time.Millisecond)
	}
	connect := func() (net.Conn, *bufio.Reader) {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprint(c, "CONNECT example.test:80 HTTP/1.1\r\nHost: example.test:80\r\n\r\n")
		b := bufio.NewReader(c)
		response, err := http.ReadResponse(b, &http.Request{Method: "CONNECT"})
		if err != nil || response.StatusCode != 200 {
			t.Fatalf("connect: %v", err)
		}
		return c, b
	}
	old, oldReader := connect()
	defer old.Close()
	oldID := <-events
	fmt.Fprint(old, "old\n")
	if line, err := oldReader.ReadString('\n'); err != nil || line != "old\n" {
		t.Fatalf("old flow: %q %v", line, err)
	}
	if err := rt.RefreshSources(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(rt.drainTimeout + 100*time.Millisecond)
	_ = old.SetDeadline(time.Now().Add(time.Second))
	fmt.Fprint(old, "unchanged\n")
	if line, err := oldReader.ReadString('\n'); err != nil || line != "unchanged\n" {
		t.Fatalf("unchanged source interrupted stream: %q %v", line, err)
	}
	_ = old.SetDeadline(time.Time{})
	if err := os.WriteFile(path, []byte(second.URL), 0600); err != nil {
		t.Fatal(err)
	}
	if err := rt.RefreshSources(context.Background()); err != nil {
		t.Fatal(err)
	}
	newer, newReader := connect()
	defer newer.Close()
	newID := <-events
	if newID == oldID {
		t.Fatal("new flow retained removed exit")
	}
	fmt.Fprint(old, "still\n")
	if line, err := oldReader.ReadString('\n'); err != nil || line != "still\n" {
		t.Fatalf("old flow interrupted before deadline: %q %v", line, err)
	}
	old.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := oldReader.ReadString('\n'); err == nil {
		t.Fatal("old flow survived deadline")
	}
	fmt.Fprint(newer, "new\n")
	newer.SetReadDeadline(time.Now().Add(time.Second))
	if line, err := newReader.ReadString('\n'); err != nil || line != "new\n" {
		t.Fatalf("new flow lost: %q %v", line, err)
	}
}

func TestCloseUnblocksRefreshWaitingForInitialSurvey(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
	}))
	defer exit.Close()
	defer close(release)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source")
	if err := os.WriteFile(path, []byte(exit.URL), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1, TimeoutMS: 10000}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := StartPortableRuntime(context.Background(), cfg, PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("initial survey did not start")
	}
	refresh := make(chan error, 1)
	go func() { refresh <- rt.RefreshSources(context.Background()) }()
	done := make(chan struct{})
	go func() { _ = rt.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("close blocked during initial survey")
	}
	select {
	case err := <-refresh:
		if err == nil {
			t.Fatal("refresh succeeded during close")
		}
	case <-time.After(time.Second):
		t.Fatal("refresh did not stop")
	}
}

func TestRetirementDeadlineDoesNotWaitForRecovery(t *testing.T) {
	controllerDone := make(chan struct{})
	aborted := make(chan struct{})
	batchClosed := make(chan struct{})
	generation := newCandidateFlowGeneration(func() error { close(batchClosed); return nil }, map[string]*runtimePool{"p": {recoveryDone: controllerDone, pool: new(pool.Pool)}})
	release, ok := generation.Acquire(func() { close(aborted) })
	if !ok {
		t.Fatal("flow acquisition")
	}
	defer release()
	generation.Seal()
	deadline, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() { _ = generation.Retire(deadline); close(done) }()
	select {
	case <-aborted:
		t.Fatal("flow aborted before deadline")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case <-aborted:
	case <-time.After(time.Second):
		t.Fatal("controller delayed flow abort")
	}
	select {
	case <-batchClosed:
		t.Fatal("batch closed under running controller")
	default:
	}
	close(controllerDone)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("retirement did not join")
	}
	select {
	case <-batchClosed:
	default:
		t.Fatal("batch was not closed")
	}
}

func seedSourceSnapshot(ctx context.Context, configured []config.Source, path string, opts source.Options) ([]source.Candidate, int) {
	inputs, err := sourcestate.InputsFromConfig(configured)
	if err != nil {
		return nil, len(configured)
	}
	manager, err := sourcestate.Open(path, inputs, opts)
	if err != nil {
		return nil, len(configured)
	}
	defer manager.Close()
	failures := 0
	if err := manager.Refresh(ctx); err != nil {
		failures = len(configured)
	}
	return manager.Snapshot(), failures
}

func TestUnhealthyColdStartPreservesLastWorkingSnapshot(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
	}))
	defer good.Close()
	var bad atomic.Bool
	subscription := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if bad.Load() {
			fmt.Fprint(w, "http://127.0.0.1:1")
		} else {
			fmt.Fprint(w, good.URL)
		}
	}))
	roots := x509.NewCertPool()
	roots.AddCert(subscription.Certificate())
	opts := source.Options{Roots: roots}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source")
	state := filepath.Join(dir, "state")
	if err := os.WriteFile(path, []byte(subscription.URL), 0600); err != nil {
		t.Fatal(err)
	}
	sources := []config.Source{{Name: "s", Path: path}}
	seeded, failures := seedSourceSnapshot(context.Background(), sources, state, opts)
	if failures != 0 || len(seeded) != 1 {
		t.Fatal("seed failed")
	}
	bad.Store(true)
	t.Setenv("HURDLY_SOURCE_STATE_FILE", state)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := startPortableRuntimeWithSourceOptions(context.Background(), cfg, PortableOptions{}, time.Minute, opts)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, _ := rt.Snapshot("p")
		if snap.Complete && len(snap.Active) == 1 && snap.Active[0].ID == seeded[0].ID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("startup survey timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	subscription.Close()
	inputs, err := sourcestate.InputsFromConfig(sources)
	if err != nil {
		t.Fatal(err)
	}
	m, err := sourcestate.Open(state, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Refresh(context.Background()); err == nil {
		t.Fatal("offline fetch succeeded")
	}
	restored := m.Snapshot()
	if len(restored) != 1 || restored[0].ID != seeded[0].ID {
		t.Fatal("cold startup overwrote last working snapshot")
	}
}

func TestStatefulStartupKeepsProgressivePoolReadiness(t *testing.T) {
	gate, slowStarted := make(chan struct{}), make(chan struct{}, 1)
	makeExit := func(slow bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
			if slow {
				select {
				case slowStarted <- struct{}{}:
				default:
				}
				<-gate
			}
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
		}))
	}
	fast, slow := makeExit(false), makeExit(true)
	defer fast.Close()
	defer slow.Close()
	defer close(gate)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
	var sources []config.Source
	for i, url := range []string{fast.URL, slow.URL} {
		path := filepath.Join(dir, fmt.Sprint(i))
		if err := os.WriteFile(path, []byte(url), 0600); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, config.Source{Name: fmt.Sprint(i), Path: path})
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1, TimeoutMS: 5000}}}}, Pools: []config.Pool{{Name: "fast", Sources: []string{"0"}, HealthProfile: "h"}, {Name: "slow", Sources: []string{"1"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "fast", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := StartPortableRuntime(context.Background(), cfg, PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow survey did not start")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		snap, _ := rt.Snapshot("fast")
		if len(snap.Active) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fast pool blocked by slow pool")
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap, _ := rt.Snapshot("slow")
	if snap.Complete {
		t.Fatal("slow pool completed before release")
	}
}

func TestFailedLiveQualificationPreservesOfflineRestartSnapshot(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
	}))
	defer good.Close()
	var bad atomic.Bool
	subscription := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if bad.Load() {
			fmt.Fprint(w, "http://127.0.0.1:1")
		} else {
			fmt.Fprint(w, good.URL)
		}
	}))
	roots := x509.NewCertPool()
	roots.AddCert(subscription.Certificate())
	opts := source.Options{Roots: roots}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path, state := filepath.Join(dir, "source"), filepath.Join(dir, "state")
	if err := os.WriteFile(path, []byte(subscription.URL), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_SOURCE_STATE_FILE", state)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	sources := []config.Source{{Name: "s", Path: path}}
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := startPortableRuntimeWithSourceOptions(context.Background(), cfg, PortableOptions{}, time.Minute, opts)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var before string
	for {
		snap, _ := rt.Snapshot("p")
		if snap.Complete && len(snap.Active) == 1 {
			before = snap.Active[0].ID
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial qualification")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := rt.RefreshSources(cancelled); err == nil {
		t.Fatal("cancelled refresh succeeded")
	}
	snapshot, _ := rt.Snapshot("p")
	if len(snapshot.Active) != 1 || snapshot.Active[0].ID != before {
		t.Fatal("cancelled refresh changed active generation")
	}
	bad.Store(true)
	if err := rt.RefreshSources(context.Background()); err == nil {
		t.Fatal("unhealthy refresh succeeded")
	}
	snap, _ := rt.Snapshot("p")
	if len(snap.Active) != 1 || snap.Active[0].ID != before {
		t.Fatal("active generation changed")
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	subscription.Close()
	inputs, err := sourcestate.InputsFromConfig(sources)
	if err != nil {
		t.Fatal(err)
	}
	m, err := sourcestate.Open(state, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Refresh(context.Background()); err == nil {
		t.Fatal("offline fetch succeeded")
	}
	restored := m.Snapshot()
	if len(restored) != 1 || restored[0].ID != before {
		t.Fatal("last working snapshot lost")
	}
}
