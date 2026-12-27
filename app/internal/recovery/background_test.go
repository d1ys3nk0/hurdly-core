package recovery

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type referenceOutbound struct{ adapter.Outbound }

func (referenceOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	a, b := net.Pipe()
	go func() {
		defer b.Close()
		r, e := http.ReadRequest(bufio.NewReader(b))
		if e == nil {
			r.Body.Close()
			time.Sleep(150 * time.Millisecond)
			fmt.Fprint(b, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
		}
	}()
	return a, nil
}
func TestBackgroundConfirmsLossAndFreshlyReadmits(t *testing.T) {
	for _, scenario := range []string{"confirmed", "disabled", "survey timeout"} {
		t.Run(scenario, func(t *testing.T) {
			enabled := scenario != "disabled"
			timeout := scenario == "survey timeout"
			var attempts atomic.Int32
			var fail atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				time.Sleep(30 * time.Millisecond)
				status := "200 OK"
				if fail.Load() {
					// Each confirmed round probes once and rechecks alongside the reference.
					// Stall only the fresh survey after the third confirmation.
					if timeout && attempts.Add(1) == 7 {
						c.SetReadDeadline(time.Now().Add(2 * time.Second))
						var one [1]byte
						c.Read(one[:])
						return
					}
					status = "503 Unavailable"
				}
				fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
			}))
			defer srv.Close()
			nodes, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(srv.URL)}}, source.Options{})
			if e != nil {
				t.Fatal(e)
			}
			batch, e := candidateroute.New(context.Background(), nodes)
			if e != nil {
				t.Fatal(e)
			}
			defer batch.Close()
			bound := batch.Candidates()
			pr := health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://fixture.test", Status: 200, Bytes: 1, Timeout: 3 * time.Second}}}}
			cfg := pool.Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: pr}
			p := new(pool.Pool)
			if e = p.Survey(context.Background(), cfg, bound); e != nil {
				t.Fatal(e)
			}
			route, e := health.NewRoute(referenceOutbound{})
			if e != nil {
				t.Fatal(e)
			}
			c, e := NewController(p, cfg, bound, Reference{Enabled: enabled, Route: route}, time.Second, time.Second)
			if e != nil {
				t.Fatal(e)
			}
			fail.Store(true)
			for i := 0; i < 3; i++ {
				if i > 0 {
					time.Sleep(time.Second)
				}
				e = c.Step(context.Background())
				if timeout && i == 2 {
					if !errors.Is(e, context.DeadlineExceeded) {
						t.Fatalf("expected full survey timeout, got %v", e)
					}
				} else if e != nil {
					t.Fatal(e)
				}
				if i < 2 && len(p.Snapshot().Active) != 1 {
					t.Fatal("premature loss")
				}
			}
			if enabled && len(p.Snapshot().Active) != 0 {
				t.Fatal("three confirmed failures not removed")
			}
			if !enabled && len(p.Snapshot().Active) != 1 {
				t.Fatal("disabled reference removed member")
			}
			fail.Store(false)
			time.Sleep(time.Second)
			if e = c.Step(context.Background()); e != nil {
				t.Fatal(e)
			}
			if len(p.Snapshot().Active) != 1 {
				t.Fatal("fresh readmission failed")
			}
		})
	}
}
