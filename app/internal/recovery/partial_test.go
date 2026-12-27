package recovery

import (
	"bufio"
	"context"
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestIncompleteRecheckPreservesCompletedEvidence(t *testing.T) {
	var delay atomic.Bool
	var nodes []source.Candidate
	for i := 0; i < 2; i++ {
		i := i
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
			if i == 1 && delay.Load() {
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
	bound := batch.Candidates()
	pr := health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://fixture.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}
	cfg := pool.Config{Minimum: 1, ActiveLimit: 2, Parallel: 2, SurveyTimeout: time.Second, Profile: pr}
	p := new(pool.Pool)
	if e = p.Survey(context.Background(), cfg, bound); e != nil {
		t.Fatal(e)
	}
	before := p.Snapshot()
	cfg.SurveyTimeout = 50 * time.Millisecond
	delay.Store(true)
	result, e := Recheck(context.Background(), p, cfg, bound, Reference{})
	if e == nil || result.Complete || result.AllFailed || result.Assessments[nodes[0].ID] != health.Healthy || result.Assessments[nodes[1].ID] != health.Inconclusive || len(p.Snapshot().Active) != len(before.Active) {
		t.Fatalf("partial evidence: %+v %v", result, e)
	}
}
