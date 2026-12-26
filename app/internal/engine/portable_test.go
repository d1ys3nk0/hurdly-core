package engine_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"golang.org/x/net/proxy"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
)

func TestPortablePoolIsolation(t *testing.T) {
	makeExit := func(label string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "CONNECT" {
				http.Error(w, "CONNECT required", 405)
				return
			}
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(b, "HTTP/1.1 200 Connection Established\r\n\r\n")
			b.Flush()
			req, e := http.ReadRequest(b.Reader)
			if e != nil {
				return
			}
			req.Body.Close()
			fmt.Fprintf(b, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(label), label)
			b.Flush()
		}))
	}
	a, b := makeExit("pool-a"), makeExit("pool-b")
	defer a.Close()
	defer b.Close()
	next := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	aa, bb := next(), next()
	for aa == bb {
		bb = next()
	}
	cfg := &config.Config{Policies: []config.Policy{{Name: "shared"}}, Listeners: []config.Listener{{Name: "a", Type: "http", Listen: aa, Pool: "a", Policy: "shared", AllowedSources: []string{"127.0.0.0/8"}}, {Name: "b", Type: "socks5", Listen: bb, Pool: "b", Policy: "shared", Authentication: true, Users: []config.User{{Username: "alice", Password: "pw"}}}}}
	exit := func(raw string) json.RawMessage {
		u, _ := url.Parse(raw)
		h, p, _ := net.SplitHostPort(u.Host)
		return json.RawMessage(fmt.Sprintf(`{"type":"http","server":%q,"server_port":%s}`, h, p))
	}
	box, err := engine.StartPortable(context.Background(), cfg, map[string]json.RawMessage{"a": exit(a.URL), "b": exit(b.URL)})
	if err != nil {
		t.Fatal(err)
	}
	defer box.Close()
	for _, tc := range []struct{ addr, user, want string }{{aa, "", "pool-a"}} {
		u := &url.URL{Scheme: "http", Host: tc.addr}
		if tc.user != "" {
			u.User = url.UserPassword(tc.user, "pw")
		}
		client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(u)}, Timeout: 5 * time.Second}
		resp, e := client.Get("http://example.test/")
		if e != nil {
			t.Fatal(e)
		}
		body, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		if e != nil || string(body) != tc.want {
			t.Fatalf("got %q %v", body, e)
		}
	}
	tunnel, err := net.DialTimeout("tcp", aa, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer tunnel.Close()
	tunnel.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprint(tunnel, "CONNECT example.test:80 HTTP/1.1\r\nHost: example.test:80\r\n\r\n")
	reader := bufio.NewReader(tunnel)
	connected, err := http.ReadResponse(reader, &http.Request{Method: "CONNECT"})
	if err != nil || connected.StatusCode != 200 {
		t.Fatalf("CONNECT: %v %v", connected, err)
	}
	fmt.Fprint(tunnel, "GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n")
	answer, err := http.ReadResponse(reader, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := io.ReadAll(answer.Body)
	answer.Body.Close()
	if err != nil || string(result) != "pool-a" {
		t.Fatalf("CONNECT response %q: %v", result, err)
	}

	dialer, err := proxy.SOCKS5("tcp", bb, &proxy.Auth{User: "alice", Password: "pw"}, &net.Dialer{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dialer.Dial("tcp", "example.test:80")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "pool-b" {
		t.Fatalf("SOCKS: %q %v", body, err)
	}
	bad, err := proxy.SOCKS5("tcp", bb, &proxy.Auth{User: "alice", Password: "wrong"}, &net.Dialer{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if c, err := bad.Dial("tcp", "example.test:80"); err == nil {
		c.Close()
		t.Fatal("incorrect credentials accepted")
	}

}

func TestPortableFailsClosed(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: addr, Pool: "missing", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr})}, Timeout: 3 * time.Second}
	resp, err := client.Get("http://example.test/")
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode < 400 {
			t.Fatalf("unexpected response %v", resp.Status)
		}
	}
	cfg.Listeners[0].AllowedSources = nil
	if _, err := engine.StartPortable(context.Background(), cfg, nil); err == nil || !strings.Contains(err.Error(), "source restrictions") {
		t.Fatalf("unrestricted listener: %v", err)
	}
}

func TestPortableRestrictionsRejectAccess(t *testing.T) {
	next := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	restricted, authenticated := next(), next()
	for restricted == authenticated {
		authenticated = next()
	}
	cfg := &config.Config{Policies: []config.Policy{{Name: "direct", DefaultAction: "direct"}}, Listeners: []config.Listener{
		{Name: "restricted", Type: "http", Listen: restricted, Pool: "p", Policy: "direct", AllowedSources: []string{"192.0.2.0/24"}},
		{Name: "authenticated", Type: "http", Listen: authenticated, Pool: "p", Policy: "direct", Authentication: true, Users: []config.User{{Username: "alice", Password: "pw"}}},
	}}
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "reached") }))
	defer dest.Close()
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	for _, u := range []*url.URL{{Scheme: "http", Host: restricted}, {Scheme: "http", Host: authenticated}, {Scheme: "http", Host: authenticated, User: url.UserPassword("alice", "wrong")}} {
		client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(u)}, Timeout: 2 * time.Second}
		resp, e := client.Get(dest.URL)
		if e == nil {
			resp.Body.Close()
			if resp.StatusCode < 400 {
				t.Fatalf("unauthorized request succeeded: %s", resp.Status)
			}
		}
	}
	u := &url.URL{Scheme: "http", Host: authenticated, User: url.UserPassword("alice", "pw")}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(u)}, Timeout: 2 * time.Second}
	resp, err := client.Get(dest.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "reached" {
		t.Fatalf("authorized: %q %v", body, err)
	}
}
