package engine_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"golang.org/x/net/proxy"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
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

func TestPortableTUNPeer(t *testing.T) {
	if os.Getenv("HURDLY_TUN_PEER") != "1" {
		t.Skip("isolated peer only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	var peerIP net.IP
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range interfaces {
		if it.Name == "eth0" {
			addrs, _ := it.Addrs()
			for _, addr := range addrs {
				ip, _, _ := net.ParseCIDR(addr.String())
				if ip.To4() != nil {
					peerIP = ip.To4()
				}
			}
		}
	}
	if peerIP == nil {
		t.Fatal("peer IPv4 missing")
	}
	dns, err := net.ListenPacket("udp", ":53")
	if err != nil {
		t.Fatal(err)
	}
	defer dns.Close()
	go func() {
		buf := make([]byte, 512)
		for {
			n, addr, e := dns.ReadFrom(buf)
			if e != nil {
				return
			}
			if n < 17 {
				continue
			}
			request := append([]byte(nil), buf[:n]...)
			end := 12
			for end < n && request[end] != 0 {
				end += int(request[end]) + 1
			}
			if end+5 > n {
				continue
			}
			end += 5
			kind := binary.BigEndian.Uint16(request[end-4 : end-2])
			response := append([]byte(nil), request[:end]...)
			response[2] = 0x81
			response[3] = 0x80
			response[6] = 0
			response[7] = 0
			if kind == 1 {
				response[7] = 1
				response = append(response, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 30, 0, 4)
				response = append(response, peerIP...)
			}
			fmt.Println("controlled DNS query")
			dns.WriteTo(response, addr)
		}
	}()
	for i, label := range []string{"pool-a", "pool-b"} {
		port := 8089 + i
		label := label
		go func() {
			server := &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			})}
			_ = server.ListenAndServe()
		}()
	}
	server := &http.Server{Addr: ":8088", Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "direct-peer") })}
	t.Fatal(server.ListenAndServe())
}

func TestPortableTUNBypass(t *testing.T) {
	peer := os.Getenv("HURDLY_TUN_TARGET")
	if peer == "" {
		t.Skip("isolated gateway only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	ip := net.ParseIP(peer)
	if ip == nil || !ip.IsPrivate() {
		t.Fatal("private peer required")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range interfaces {
		if it.Name != "lo" && it.Name != "eth0" {
			t.Fatalf("unexpected interface %s", it.Name)
		}
	}
	cfg := &config.Config{Policies: []config.Policy{{Name: "tun", DefaultAction: "block"}}, Listeners: []config.Listener{{Name: "tun", Type: "tun", Pool: "p", Policy: "tun", TUNAddress: []string{"172.30.0.1/30"}, TUNRoutes: []string{peer + "/32"}}}}
	request := func() (string, error) {
		client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{Proxy: nil}}
		resp, err := client.Get("http://" + net.JoinHostPort(peer, "8088"))
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return string(body), err
	}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if body, err := request(); err == nil {
		instance.Close()
		t.Fatalf("TUN block escaped: %q", body)
	}
	if err = instance.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Policies[0].DefaultAction = "direct"

	next := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	httpAddr, socksAddr := next(), next()
	for httpAddr == socksAddr {
		socksAddr = next()
	}
	cfg.Policies = append(cfg.Policies, config.Policy{Name: "proxy"})
	directAddr := next()
	for directAddr == httpAddr || directAddr == socksAddr {
		directAddr = next()
	}
	cfg.Listeners = append(cfg.Listeners, config.Listener{Name: "resolve", Type: "http", Listen: directAddr, Pool: "p", Policy: "tun", AllowedSources: []string{"127.0.0.0/8"}})
	cfg.Listeners = append(cfg.Listeners, config.Listener{Name: "http", Type: "http", Listen: httpAddr, Pool: "a", Policy: "proxy", AllowedSources: []string{"127.0.0.0/8"}}, config.Listener{Name: "socks", Type: "socks5", Listen: socksAddr, Pool: "b", Policy: "proxy", Authentication: true, Users: []config.User{{Username: "alice", Password: "pw"}}})
	options := func(raw string) json.RawMessage {
		u, _ := url.Parse(raw)
		h, p, _ := net.SplitHostPort(u.Host)
		return json.RawMessage(fmt.Sprintf(`{"type":"http","server":%q,"server_port":%s}`, h, p))
	}
	instance, err = engine.StartPortable(context.Background(), cfg, map[string]json.RawMessage{"a": options("http://" + net.JoinHostPort(peer, "8089")), "b": options("http://" + net.JoinHostPort(peer, "8090"))})
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	body, err := request()
	if err != nil || body != "direct-peer" {
		t.Fatalf("TUN direct: %q %v", body, err)
	}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: httpAddr})}, Timeout: 3 * time.Second}
	response, err := client.Get("http://" + net.JoinHostPort(peer, "8088"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || string(got) != "pool-a" {
		t.Fatalf("HTTP proxy: %q %v", got, err)
	}
	dialer, err := proxy.SOCKS5("tcp", socksAddr, &proxy.Auth{User: "alice", Password: "pw"}, &net.Dialer{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dialer.Dial("tcp", net.JoinHostPort(peer, "8088"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", peer)
	response, err = http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || string(got) != "pool-b" {
		t.Fatalf("SOCKS proxy: %q %v", got, err)
	}
	body, err = request()
	if err != nil || body != "direct-peer" {
		t.Fatalf("TUN direct after proxies: %q %v", body, err)
	}
	// The local resolver is the peer and lies inside the captured TUN route.
	// A direct decision for this proxy listener must resolve and dial outside TUN.
	resolving := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: directAddr})}, Timeout: 3 * time.Second}
	resolved, err := resolving.Get("http://destination.hurdly.test:8088/")
	if err != nil {
		t.Fatal(err)
	}
	resolvedBody, err := io.ReadAll(resolved.Body)
	resolved.Body.Close()
	if err != nil || string(resolvedBody) != "direct-peer" {
		t.Fatalf("resolver bypass: %q %v", resolvedBody, err)
	}
}

func TestPortableGatewayRoutesUnchanged(t *testing.T) {
	if os.Getenv("HURDLY_GATEWAY_ROUTES") != "1" {
		t.Skip("isolated Linux gateway only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("Docker container required")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range interfaces {
		if it.Name != "lo" && it.Name != "eth0" {
			t.Fatalf("unexpected interface %s", it.Name)
		}
	}
	snapshot := func() string {
		a, err := os.ReadFile("/proc/net/route")
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile("/proc/net/ipv6_route")
		if err != nil {
			t.Fatal(err)
		}
		return string(a) + string(b)
	}
	before := snapshot()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "http", Type: "http", Listen: addr, Pool: "p", Policy: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	during := snapshot()
	if err = instance.Close(); err != nil {
		t.Fatal(err)
	}
	after := snapshot()
	if before != during || before != after {
		t.Fatal("gateway changed namespace routes")
	}
}
