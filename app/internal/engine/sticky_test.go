package engine_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

func TestStickyAuthenticatedSOCKSReconnects(t *testing.T) {
	exit := func() *httptest.Server {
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
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
		}))
	}
	a, b := exit(), exit()
	defer a.Close()
	defer b.Close()
	paths := []string{filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")}
	for i, u := range []string{a.URL, b.URL} {
		if err := os.WriteFile(paths[i], []byte(u), 0600); err != nil {
			t.Fatal(err)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "a", Path: paths[0]}, {Name: "b", Path: paths[1]}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/health", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"a", "b"}, HealthProfile: "h", Strategy: "sticky", Affinity: "username"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", Authentication: true, Users: []config.User{{Username: "alice", Password: "pw"}, {Username: "bob", Password: "pw"}}}}}
	events := make(chan string, 10)
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{OnSelected: func(_ routing.Decision, id string) { events <- id }})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s, _ := rt.Snapshot("p")
		if s.Complete && len(s.Active) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qualification timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
	connect := func(user string) string {
		t.Helper()
		c, e := net.DialTimeout("tcp", addr, time.Second)
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		c.Write([]byte{5, 1, 2})
		response := make([]byte, 2)
		if _, e = io.ReadFull(c, response); e != nil || response[1] != 2 {
			t.Fatalf("method %v %v", response, e)
		}
		auth := append([]byte{1, byte(len(user))}, []byte(user)...)
		auth = append(auth, 2, 'p', 'w')
		c.Write(auth)
		if _, e = io.ReadFull(c, response); e != nil || response[1] != 0 {
			t.Fatalf("auth %v %v", response, e)
		}
		host := "example.test"
		request := append([]byte{5, 1, 0, 3, byte(len(host))}, []byte(host)...)
		request = append(request, 0, 80)
		c.Write(request)
		reply := make([]byte, 10)
		if _, e = io.ReadFull(c, reply); e != nil || reply[1] != 0 {
			t.Fatalf("connect %v %v", reply, e)
		}
		select {
		case id := <-events:
			return id
		case <-time.After(time.Second):
			t.Fatal("missing selection")
			return ""
		}
	}
	alice := connect("alice")
	bob := connect("bob")
	if alice == bob {
		t.Fatal("users shared assignment")
	}
	if connect("alice") != alice || connect("bob") != bob {
		t.Fatal("assignment changed across reconnects")
	}
}
