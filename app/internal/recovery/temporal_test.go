package recovery

import (
	"bufio"
	"context"
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

func TestPeerEvidenceRequiresOverlappingProbeWindows(t *testing.T) {
	start := time.Now()
	profile := health.Profile{Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true}}}
	failed := health.Decision{Results: [][]health.Measurement{{{At: start, Duration: time.Second}}}}
	peer := func(at time.Time) health.Decision {
		return health.Decision{Results: [][]health.Measurement{{{OK: true, At: at, Duration: time.Second}}}}
	}
	if corroborated(failed, map[string]health.Decision{"failed": failed, "peer": peer(start.Add(2 * time.Second))}, "failed", profile) {
		t.Fatal("provider recovery after failed probe classified as node loss")
	}
	if !corroborated(failed, map[string]health.Decision{"failed": failed, "peer": peer(start.Add(500 * time.Millisecond))}, "failed", profile) {
		t.Fatal("overlapping peer success did not confirm path failure")
	}
}

func TestSequentialProviderRecoveryRetainsMembers(t *testing.T) {
	var phase atomic.Bool
	var calls atomic.Int32
	var nodes []source.Candidate
	for i := 0; i < 2; i++ {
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
			status := "200 OK"
			if phase.Load() && calls.Add(1) == 1 {
				status = "503 Unavailable"
			}
			fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
		}))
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
	cfg := pool.Config{Minimum: 1, ActiveLimit: 2, Parallel: 1, SurveyTimeout: time.Second, Profile: pr}
	p := new(pool.Pool)
	if e = p.Survey(context.Background(), cfg, bound); e != nil {
		t.Fatal(e)
	}
	before := p.Snapshot()
	phase.Store(true)
	result, e := Recheck(context.Background(), p, cfg, bound, Reference{})
	if e != nil {
		t.Fatal(e)
	}
	after := p.Snapshot()
	if len(result.Lost) != 0 || len(after.Active) != len(before.Active) {
		t.Fatalf("provider recovery removed member: %+v %+v", result, after)
	}
}
