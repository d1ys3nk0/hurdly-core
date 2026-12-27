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

func TestConfirmedLossSurvivesReserveTimeout(t *testing.T) {
	var slow atomic.Bool
	var nodes []source.Candidate
	for i := 0; i < 2; i++ {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			if slow.Load() {
				time.Sleep(200 * time.Millisecond)
			}
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
		}))
		defer s.Close()
		n, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(s.URL)}}, source.Options{})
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
	p := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 2, SurveyTimeout: time.Second, Profile: profile()}
	bound := batch.Candidates()
	if e = p.Survey(context.Background(), cfg, bound); e != nil {
		t.Fatal(e)
	}
	before := p.Snapshot()
	slow.Store(true)
	cfg.SurveyTimeout = 50 * time.Millisecond
	if err := p.ReplaceLost(context.Background(), cfg, bound, before.Generation, []string{before.Active[0].ID}); err != nil {
		t.Fatalf("confirmed removal: %v", err)
	}
	after := p.Snapshot()
	for _, m := range after.Active {
		if m.ID == before.Active[0].ID {
			t.Fatal("confirmed lost member remained active")
		}
	}
}
