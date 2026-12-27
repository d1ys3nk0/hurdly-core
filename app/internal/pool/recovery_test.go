package pool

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
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestReplaceLostFreshlyQualifiesReserve(t *testing.T) {
	for _, failing := range []bool{false, true} {
		t.Run(fmt.Sprint(failing), func(t *testing.T) {
			var fail atomic.Bool
			proxy := func() *httptest.Server {
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
					status := "200 OK"
					if fail.Load() {
						status = "503 Unavailable"
					}
					fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
				}))
			}
			a, b := proxy(), proxy()
			defer a.Close()
			defer b.Close()
			nodes, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(a.URL + "\n" + b.URL)}}, source.Options{})
			if err != nil {
				t.Fatal(err)
			}
			batch, err := candidateroute.New(context.Background(), nodes)
			if err != nil {
				t.Fatal(err)
			}
			defer batch.Close()
			bound := batch.Candidates()
			cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
			p := new(Pool)
			if err := p.Survey(context.Background(), cfg, bound); err != nil {
				t.Fatal(err)
			}
			initial := p.Snapshot()
			if len(initial.Active) != 1 || len(initial.Reserve) != 1 {
				t.Fatalf("initial: %+v", initial)
			}
			fail.Store(failing)
			if err := p.ReplaceLost(context.Background(), cfg, bound, initial.Generation, []string{initial.Active[0].ID}); err != nil {
				t.Fatal(err)
			}
			s := p.Snapshot()
			if failing {
				if len(s.Active) != 0 || s.State != Degraded {
					t.Fatalf("stale reserve admitted: %+v", s)
				}
			} else if len(s.Active) != 1 || s.Active[0].ID != initial.Reserve[0].ID || s.State != Ready {
				t.Fatalf("fresh reserve not promoted: %+v", s)
			}
			if err := p.ReplaceLost(context.Background(), cfg, bound, initial.Generation, []string{initial.Active[0].ID}); err == nil {
				t.Fatal("stale transition accepted")
			}
		})
	}
}
