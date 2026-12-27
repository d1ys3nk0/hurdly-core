package engine_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

func TestPortableRuntimeImportsQualifiesAndProxies(t *testing.T) {
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, e := w.(http.Hijacker).Hijack()
		if e != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, e := http.ReadRequest(bufio.NewReader(b))
		if e != nil {
			return
		}
		req.Body.Close()
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
	}))
	defer exit.Close()
	path := filepath.Join(t.TempDir(), "nodes")
	if err := os.WriteFile(path, []byte(exit.URL), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	u := &url.URL{Scheme: "http", Host: addr}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(u)}, Timeout: time.Second}
	var response *http.Response
	deadline := time.Now().Add(5 * time.Second)
	for {
		response, err = client.Get("http://example.test/")
		if err == nil && response.StatusCode == http.StatusOK {
			break
		}
		if err == nil {
			response.Body.Close()
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if string(body) != "x" {
		t.Fatalf("body %q", body)
	}
}

func TestPortableRuntimeServesReadyPoolDuringOtherSurvey(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	makeExit := func(block bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e != nil {
				return
			}
			req.Body.Close()
			if block {
				select {
				case started <- struct{}{}:
				default:
				}
				<-gate
			}
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
		}))
	}
	a, b := makeExit(false), makeExit(true)
	defer a.Close()
	defer b.Close()
	dir := t.TempDir()
	paths := []string{filepath.Join(dir, "a"), filepath.Join(dir, "b")}
	for i, v := range []string{a.URL, b.URL} {
		if err := os.WriteFile(paths[i], []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
	}
	next := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	addrA, addrB := next(), next()
	for addrA == addrB {
		addrB = next()
	}
	cfg := &config.Config{Sources: []config.Source{{Name: "a", Path: paths[0]}, {Name: "b", Path: paths[1]}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1, TimeoutMS: 5000}}}}, Pools: []config.Pool{{Name: "a", Sources: []string{"a"}, HealthProfile: "h"}, {Name: "b", Sources: []string{"b"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: addrA, Pool: "a", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}, {Name: "b", Type: "http", Listen: addrB, Pool: "b", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		close(gate)
		t.Fatal(err)
	}
	defer runtime.Close()
	defer close(gate)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("slow survey did not start")
	}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addrA})}, Timeout: time.Second}
	deadline := time.Now().Add(time.Second)
	for {
		resp, e := client.Get("http://example.test/")
		if e == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == 200 && string(body) == "x" {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("ready pool unavailable while other survey blocked")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPortableRuntimeHeldStreamsAcrossManualChange(t *testing.T) {
	makeExit := func(label string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			reader := bufio.NewReader(b)
			for {
				req, e := http.ReadRequest(reader)
				if e != nil {
					return
				}
				req.Body.Close()
				body := label
				if req.URL.Path == "/health" {
					body = "x"
				}
				fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
			}
		}))
	}
	a, b, c := makeExit("a"), makeExit("b"), makeExit("c")
	defer a.Close()
	defer b.Close()
	defer c.Close()
	dir := t.TempDir()
	servers := []*httptest.Server{a, b, c}
	sources := make([]config.Source, 3)
	for i, s := range servers {
		path := filepath.Join(dir, fmt.Sprint(i))
		if err := os.WriteFile(path, []byte(s.URL), 0600); err != nil {
			t.Fatal(err)
		}
		sources[i] = config.Source{Name: fmt.Sprint(i), Path: path}
	}
	next := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	x, y := next(), next()
	for x == y {
		y = next()
	}
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "a", Sources: []string{"0"}, HealthProfile: "h"}, {Name: "b", Sources: []string{"1", "2"}, HealthProfile: "h", Strategy: "manual"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: x, Pool: "a", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}, {Name: "b", Type: "http", Listen: y, Pool: "b", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		sa, _ := rt.Snapshot("a")
		sb, _ := rt.Snapshot("b")
		if len(sa.Active) == 1 && len(sb.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pools did not qualify")
		}
		time.Sleep(10 * time.Millisecond)
	}
	sb, _ := rt.Snapshot("b")
	if err = rt.Pin(context.Background(), "b", sb.Active[0].ID); err != nil {
		t.Fatal(err)
	}
	tunnel := func(addr string) (net.Conn, *bufio.Reader) {
		conn, e := net.Dial("tcp", addr)
		if e != nil {
			t.Fatal(e)
		}
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		fmt.Fprint(conn, "CONNECT example.test:80 HTTP/1.1\r\nHost: example.test:80\r\n\r\n")
		reader := bufio.NewReader(conn)
		resp, e := http.ReadResponse(reader, &http.Request{Method: "CONNECT"})
		if e != nil || resp.StatusCode != 200 {
			t.Fatalf("CONNECT %v %v", resp, e)
		}
		return conn, reader
	}
	read := func(conn net.Conn, reader *bufio.Reader) string {
		fmt.Fprint(conn, "GET /data HTTP/1.1\r\nHost: example.test\r\n\r\n")
		resp, e := http.ReadResponse(reader, &http.Request{Method: "GET"})
		if e != nil {
			t.Fatal(e)
		}
		body, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		if e != nil {
			t.Fatal(e)
		}
		return string(body)
	}
	ca, ra := tunnel(x)
	defer ca.Close()
	cb, rb := tunnel(y)
	defer cb.Close()
	if got := read(ca, ra); got != "a" {
		t.Fatalf("first pool %q", got)
	}
	old := read(cb, rb)
	if old != "b" && old != "c" {
		t.Fatalf("second pool %q", old)
	}
	if err = rt.Pin(context.Background(), "b", sb.Active[1].ID); err != nil {
		t.Fatal(err)
	}
	if got := read(ca, ra); got != "a" {
		t.Fatalf("unrelated stream changed: %q", got)
	}
	if got := read(cb, rb); got != old {
		t.Fatalf("existing stream retargeted: %q", got)
	}
	cc, rc := tunnel(y)
	defer cc.Close()
	if got := read(cc, rc); got == old || (got != "b" && got != "c") {
		t.Fatalf("new stream did not change exit: %q", got)
	}
}

func TestPortableRuntimeFastestRespondsToNewMeasurements(t *testing.T) {
	var slowA, slowB atomic.Bool
	slowB.Store(true)
	makeExit := func(delay *atomic.Bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e != nil {
				return
			}
			req.Body.Close()
			if delay.Load() {
				time.Sleep(80 * time.Millisecond)
			}
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
		}))
	}
	a, b := makeExit(&slowA), makeExit(&slowB)
	defer a.Close()
	defer b.Close()
	dir := t.TempDir()
	pa, pb := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	if err := os.WriteFile(pa, []byte(a.URL), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pb, []byte(b.URL), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "a", Path: pa}, {Name: "b", Path: pb}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"a", "b"}, HealthProfile: "h", Strategy: "fastest"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	events := make(chan string, 8)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if s.Complete && len(s.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("survey incomplete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr}), DisableKeepAlives: true}, Timeout: time.Second}
	request := func() string {
		resp, e := client.Get("http://example.test/")
		if e != nil {
			t.Fatal(e)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		select {
		case id := <-events:
			return id
		case <-time.After(time.Second):
			t.Fatal("missing selection")
			return ""
		}
	}
	before := request()
	slowA.Store(true)
	slowB.Store(false)
	if err = rt.Resurvey(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	after := request()
	if before == after {
		t.Fatal("fastest selection did not change after measured latency shift")
	}
}

func TestPortableDirectWhileSourceLoading(t *testing.T) {
	stalled, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	go func() {
		c, e := stalled.Accept()
		if e != nil {
			return
		}
		defer c.Close()
		close(entered)
		<-release
	}()
	defer close(release)
	path := filepath.Join(t.TempDir(), "source")
	if err = os.WriteFile(path, []byte("https://"+stalled.Addr().String()), 0600); err != nil {
		t.Fatal(err)
	}
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "direct") }))
	defer dst.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r", DefaultAction: "direct"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("source request did not start")
	}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr})}, Timeout: time.Second}
	resp, err := client.Get(dst.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "direct" {
		t.Fatalf("response %q", body)
	}
}

func TestPortableFIFOInputDoesNotBlockShutdown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FIFO unsupported")
	}
	path := filepath.Join(t.TempDir(), "fifo")
	if err := exec.Command("mkfifo", path).Run(); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for rt.SourceFailures() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if rt.SourceFailures() != 1 {
		t.Fatal("FIFO was not rejected")
	}
	done := make(chan error, 1)
	go func() { done <- rt.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked")
	}
}

func TestPortableLoadsSubscriptionsConcurrently(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	defer close(release)
	var listeners []net.Listener
	var sources []config.Source
	for i := 0; i < 2; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		defer l.Close()
		go func(l net.Listener) {
			c, e := l.Accept()
			if e != nil {
				return
			}
			defer c.Close()
			entered <- struct{}{}
			<-release
		}(l)
		path := filepath.Join(t.TempDir(), "source")
		if err = os.WriteFile(path, []byte("https://"+l.Addr().String()), 0600); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, config.Source{Name: fmt.Sprint(i), Path: path})
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: sources, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"0", "1"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("source imports were serialized")
		}
	}
}

func TestPortableCloseCancelsResurvey(t *testing.T) {
	var block atomic.Bool
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, e := w.(http.Hijacker).Hijack()
		if e != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, e := http.ReadRequest(bufio.NewReader(b))
		if e != nil {
			return
		}
		req.Body.Close()
		if block.Load() {
			entered <- struct{}{}
			<-release
		}
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
	}))
	defer func() { close(release); exit.Close() }()
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, []byte(exit.URL), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1, TimeoutMS: 10000}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if s.Complete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(time.Millisecond)
	}
	block.Store(true)
	done := make(chan error, 1)
	go func() { done <- rt.Resurvey(context.Background(), "p") }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("resurvey did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- rt.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not cancel resurvey")
	}
	if err := <-done; err == nil {
		t.Fatal("resurvey unexpectedly succeeded")
	}
	if err := rt.Resurvey(context.Background(), "p"); err == nil {
		t.Fatal("accepted resurvey after close")
	}
}
