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
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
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
