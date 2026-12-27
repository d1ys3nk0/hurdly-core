package recovery

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestRecheckDistinguishesPartialAndSharedFailure(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			var failures [2]atomic.Bool
			var servers [2]*httptest.Server
			var nodes []source.Candidate
			for i := range servers {
				i := i
				servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
					if failures[i].Load() {
						status = "503 Unavailable"
					}
					fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
				}))
				defer servers[i].Close()
				n, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(servers[i].URL)}}, source.Options{})
				if e != nil {
					t.Fatal(e)
				}
				nodes = append(nodes, n...)
			}
			batch, e := candidateroute.New(context.Background(), nodes)
			if e != nil {
				t.Fatal(e)
			}
			defer batch.Close()
			bound := batch.Candidates()
			profile := health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://fixture.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}
			cfg := pool.Config{Minimum: 1, ActiveLimit: 1, Parallel: 2, SurveyTimeout: time.Second, Profile: profile}
			p, other := new(pool.Pool), new(pool.Pool)
			if e = p.Survey(context.Background(), cfg, bound); e != nil {
				t.Fatal(e)
			}
			if e = other.Survey(context.Background(), cfg, bound); e != nil {
				t.Fatal(e)
			}
			before := p.Snapshot()
			otherBefore := other.Snapshot()
			for i, n := range nodes {
				if shared || n.ID == before.Active[0].ID {
					failures[i].Store(true)
				}
			}
			result, e := Recheck(context.Background(), p, cfg, bound, Reference{})
			if e != nil {
				t.Fatal(e)
			}
			after := p.Snapshot()
			if shared {
				if len(result.Lost) != 0 || after.Active[0].ID != before.Active[0].ID {
					t.Fatalf("shared outage: %+v %+v", result, after)
				}
			} else if len(result.Lost) != 1 || after.Active[0].ID == before.Active[0].ID {
				t.Fatalf("partial: %+v %+v", result, after)
			}
			if other.Snapshot().Active[0].ID != otherBefore.Active[0].ID {
				t.Fatal("other pool changed")
			}
		})
	}
}
