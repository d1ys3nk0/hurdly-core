package engine_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
)

func TestPortableHTTPSourceRestriction(t *testing.T) {
	const responseBody = "fixture application response"
	for _, method := range []string{http.MethodGet, http.MethodConnect} {
		for _, tc := range []struct {
			name   string
			prefix string
			allow  bool
		}{
			{"allowed", "127.0.0.0/8", true},
			{"denied", "192.0.2.0/24", false},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				var requests atomic.Int32
				target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					_, _ = io.WriteString(w, responseBody)
				}))
				defer target.Close()

				socket, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				address := socket.Addr().String()
				socket.Close()

				cfg := &config.Config{
					Pools:    []config.Pool{{Name: "unused"}},
					Policies: []config.Policy{{Name: "direct", DefaultAction: "direct"}},
					Listeners: []config.Listener{{
						Name: "http", Type: "http", Listen: address, Pool: "unused", Policy: "direct",
						AllowedSources: []string{tc.prefix},
					}},
				}
				gateway, err := engine.StartPortableRuntime(t.Context(), cfg, engine.PortableOptions{})
				if err != nil {
					t.Fatal(err)
				}
				defer gateway.Close()

				assertDenied := func() {
					t.Helper()
					if count := requests.Load(); count != 0 {
						t.Errorf("denied request reached the target %d times", count)
					}
					if count := gateway.BlockedReasons()["source_denied"]; count != 1 {
						t.Errorf("source denial count = %d, want 1", count)
					}
				}
				conn, err := net.DialTimeout("tcp", address, 3*time.Second)
				if err != nil {
					// The peer can reset the connection before DialTimeout returns.
					if !tc.allow && errors.Is(err, syscall.ECONNRESET) {
						assertDenied()
						return
					}
					t.Fatal(err)
				}
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}

				host := strings.TrimPrefix(target.URL, "http://")
				var request string
				if method == http.MethodConnect {
					// Send the application request with CONNECT so the peer must
					// reject or forward real payload even before the client reads.
					request = fmt.Sprintf("CONNECT %[1]s HTTP/1.1\r\nHost: %[1]s\r\n\r\nGET /fixture HTTP/1.1\r\nHost: %[1]s\r\nConnection: close\r\n\r\n", host)
				} else {
					request = fmt.Sprintf("GET %s/fixture HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", target.URL, host)
				}
				_, writeErr := io.WriteString(conn, request)
				reader := bufio.NewReader(conn)
				if !tc.allow {
					data, readErr := io.ReadAll(reader)
					if timeout, ok := readErr.(net.Error); ok && timeout.Timeout() {
						t.Fatal("denied connection stayed open")
					}
					if len(data) != 0 {
						t.Errorf("denied connection received proxy response %q", data)
					}
					assertDenied()
					return
				}
				if writeErr != nil {
					t.Fatal(writeErr)
				}
				if method == http.MethodConnect {
					res, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
					if err != nil {
						t.Fatal(err)
					}
					if res.StatusCode != http.StatusOK {
						t.Fatalf("CONNECT returned %s", res.Status)
					}
				}
				res, err := http.ReadResponse(reader, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				data, err := io.ReadAll(res.Body)
				if err != nil || res.StatusCode != http.StatusOK || string(data) != responseBody {
					t.Fatalf("application response %s %q, error %v", res.Status, data, err)
				}
				if count := requests.Load(); count != 1 {
					t.Fatalf("target received %d requests, want 1", count)
				}
			})
		}
	}
}
