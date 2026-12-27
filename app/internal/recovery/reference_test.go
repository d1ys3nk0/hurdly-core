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

func TestReferenceConfirmationNeedsOverlappingFailures(t *testing.T) {
	now := time.Now()
	p := health.Profile{Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true}}}
	failure := health.Decision{Results: [][]health.Measurement{{{At: now, Duration: time.Second}}}}
	reference := health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, At: now.Add(2 * time.Second), Duration: time.Second}}}}
	if confirmedByReference(map[string]health.Decision{"a": failure}, reference, p) {
		t.Fatal("provider recovery counted as confirmed loss")
	}
	reference.Results[0][0].At = now.Add(time.Millisecond)
	if !confirmedByReference(map[string]health.Decision{"a": failure}, reference, p) {
		t.Fatal("overlapping reference did not confirm")
	}
}

func TestProviderRecoversBeforeReferenceConfirmation(t *testing.T) {
	var phase atomic.Bool
	var calls atomic.Int32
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
	ref, e := health.NewRoute(referenceOutbound{})
	if e != nil {
		t.Fatal(e)
	}
	phase.Store(true)
	result, e := Recheck(context.Background(), p, cfg, bound, Reference{Enabled: true, Route: ref})
	if e != nil {
		t.Fatal(e)
	}
	if result.AllFailed || len(result.Lost) != 0 || len(p.Snapshot().Active) != 1 {
		t.Fatalf("transient provider loss: %+v", result)
	}
}
