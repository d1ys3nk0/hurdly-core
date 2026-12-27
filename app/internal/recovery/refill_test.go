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

func TestBackgroundSurveysInitiallyUnavailableCandidate(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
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
	pr := health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://fixture.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}
	cfg := pool.Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: pr}
	p := new(pool.Pool)
	if e = p.Survey(context.Background(), cfg, bound); e != nil {
		t.Fatal(e)
	}
	c, e := NewController(p, cfg, bound, Reference{}, time.Second, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	fail.Store(false)
	if e = c.Step(context.Background()); e != nil {
		t.Fatal(e)
	}
	if len(p.Snapshot().Active) != 0 {
		t.Fatal("cooldown bypassed")
	}
	time.Sleep(time.Second)
	if e = c.Step(context.Background()); e != nil {
		t.Fatal(e)
	}
	if len(p.Snapshot().Active) != 1 {
		t.Fatal("candidate not freshly admitted")
	}
}

func TestBackgroundRefillsRecoveredReserveAfterFullLoss(t *testing.T) {
	var failures [2]atomic.Bool
	var servers []*httptest.Server
	var nodes []source.Candidate
	for i := 0; i < 2; i++ {
		i := i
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
			if failures[i].Load() {
				status = "503 Unavailable"
			}
			fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
		}))
		servers = append(servers, srv)
		defer srv.Close()
		n, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(srv.URL)}}, source.Options{})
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
	cfg := pool.Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: pr}
	p := new(pool.Pool)
	if e = p.Survey(context.Background(), cfg, bound); e != nil {
		t.Fatal(e)
	}
	initial := p.Snapshot()
	reference, e := health.NewRoute(referenceOutbound{})
	if e != nil {
		t.Fatal(e)
	}
	c, e := NewController(p, cfg, bound, Reference{Enabled: true, Route: reference}, time.Second, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	failures[0].Store(true)
	failures[1].Store(true)
	for i := 0; i < 3; i++ {
		if i > 0 {
			time.Sleep(time.Second)
		}
		if e = c.Step(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	if len(p.Snapshot().Active) != 0 {
		t.Fatal("pool not lost")
	}
	for i, n := range nodes {
		if n.ID == initial.Reserve[0].ID {
			failures[i].Store(false)
		}
	}
	time.Sleep(time.Second)
	if e = c.Step(context.Background()); e != nil {
		t.Fatal(e)
	}
	s := p.Snapshot()
	if len(s.Active) != 1 {
		t.Fatalf("pool did not refill: %+v", s)
	}
	if s.Active[0].ID != initial.Reserve[0].ID {
		t.Fatal("wrong member admitted")
	}
}
