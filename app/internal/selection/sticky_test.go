package selection_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/selection"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestStickyFailureExpiryAndConcurrency(t *testing.T) {
	var failures [2]atomic.Bool
	exit := func(i int) *httptest.Server {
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
			if failures[i].Load() {
				fmt.Fprint(c, "HTTP/1.1 503 Bad\r\nContent-Length: 1\r\n\r\nx")
			} else {
				fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
			}
		}))
	}
	a, b := exit(0), exit(1)
	defer a.Close()
	defer b.Close()
	ctx := context.Background()
	nodes, err := source.Import(ctx, []source.Input{{Name: "a", Data: []byte(a.URL)}, {Name: "b", Data: []byte(b.URL)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := candidateroute.New(ctx, nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer batch.Close()
	candidates := batch.Candidates()
	p := new(pool.Pool)
	cfg := pool.Config{Minimum: 1, ActiveLimit: 2, Parallel: 2, SurveyTimeout: time.Second, Profile: health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://example.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}}
	survey := func() {
		t.Helper()
		if err := p.Survey(ctx, cfg, candidates); err != nil {
			t.Fatal(err)
		}
	}
	survey()
	// Different textual forms of the same host and mapped address share a key.
	for _, mode := range []string{"", "destination", "source-ip-destination"} {
		sel, _ := selection.New("sticky", p, candidates)
		sel.ConfigureSticky(mode, false, time.Hour, 10)
		first := selection.Flow{Source: netip.MustParseAddr("::ffff:192.0.2.1"), Destination: "EXAMPLE.TEST.", Port: 80}
		second := selection.Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: "example.test", Port: 80}
		a, release, err := sel.AcquireFlow(first)
		if err != nil {
			t.Fatal(err)
		}
		release()
		b, release, err := sel.AcquireFlow(second)
		if err != nil {
			t.Fatal(err)
		}
		release()
		if a.ID() != b.ID() {
			t.Fatalf("%s normalization changed assignment", mode)
		}
		third := second
		if mode == "destination" || mode == "source-ip-destination" {
			third.Destination = "other.test"
		} else {
			third.Source = netip.MustParseAddr("192.0.2.2")
		}
		c, release, err := sel.AcquireFlow(third)
		if err != nil {
			t.Fatal(err)
		}
		release()
		if c.ID() == a.ID() {
			t.Fatalf("%s distinct key did not get independent assignment", mode)
		}
		again, release, err := sel.AcquireFlow(second)
		if err != nil {
			t.Fatal(err)
		}
		release()
		if again.ID() != a.ID() {
			t.Fatalf("%s reconnect changed assignment", mode)
		}
		if _, _, err := sel.AcquireFlow(selection.Flow{}); err == nil || errors.Is(err, selection.ErrUnavailable) {
			t.Fatalf("%s missing key must not be reported as exhausted pool: %v", mode, err)
		}
	}
	normal, _ := selection.New("sticky", p, candidates)
	normal.ConfigureSticky("username", false, time.Hour, 2)
	strict, _ := selection.New("sticky", p, candidates)
	strict.ConfigureSticky("username", true, 500*time.Millisecond, 2)
	expiring, _ := selection.New("sticky", p, candidates)
	expiring.ConfigureSticky("username", true, 100*time.Millisecond, 2)
	flow := selection.Flow{Username: "alice"}
	get := func(s *selection.Selector, f selection.Flow) (string, error) {
		c, release, e := s.AcquireFlow(f)
		if e == nil {
			release()
			return c.ID(), nil
		}
		return "", e
	}
	original, e := get(normal, flow)
	if e != nil {
		t.Fatal(e)
	}
	if _, e := get(expiring, flow); e != nil {
		t.Fatal(e)
	}
	strictID, e := get(strict, flow)
	if e != nil || strictID != original {
		t.Fatal("initial selection", e)
	}
	// Candidate order follows imported source order.
	failed := 0
	for i, c := range candidates {
		if c.ID() == original {
			failed = i
		}
	}
	failures[failed].Store(true)
	survey()
	replacement, e := get(normal, flow)
	if e != nil || replacement == original {
		t.Fatal("replacement unavailable", e)
	}
	if _, e = get(strict, flow); e == nil {
		t.Fatal("strict affinity bypassed failure")
	}
	if _, e = get(strict, selection.Flow{Username: "bob"}); e != nil {
		t.Fatal("unrelated identity blocked", e)
	}
	time.Sleep(120 * time.Millisecond)
	if got, err := get(expiring, flow); err != nil || got != replacement {
		t.Fatal("strict did not reassign after expiry", err)
	}
	failures[failed].Store(false)
	survey()
	if got, _ := get(normal, flow); got != replacement {
		t.Fatal("recovery reverted assignment")
	}
	if got, _ := get(strict, flow); got != original {
		t.Fatal("strict did not recover")
	}
	if _, e = get(normal, selection.Flow{}); e == nil {
		t.Fatal("missing username accepted")
	}
	if _, e = get(normal, selection.Flow{Username: "bob"}); e != nil {
		t.Fatal(e)
	}
	if _, e = get(normal, selection.Flow{Username: "carol"}); e == nil {
		t.Fatal("capacity was not bounded")
	}
	time.Sleep(550 * time.Millisecond)
	if _, e = get(strict, selection.Flow{Username: "carol"}); e != nil {
		t.Fatal("expired capacity not cleaned", e)
	}
	var wg sync.WaitGroup
	type result struct {
		id  string
		err error
	}
	results := make(chan result, 50)
	start := make(chan struct{})
	ready := make(chan struct{}, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			id, err := get(normal, flow)
			results <- result{id, err}
		}()
	}
	for i := 0; i < 50; i++ {
		<-ready
	}
	close(start)
	wg.Wait()
	close(results)
	count := 0
	for r := range results {
		count++
		if r.err != nil || r.id != replacement {
			t.Fatalf("concurrent acquisition: id=%q err=%v", r.id, r.err)
		}
	}
	if count != 50 {
		t.Fatalf("got %d concurrent results, want 50", count)
	}
	// The same candidate batch may be shared, but removal and assignments are pool-local.
	otherPool := new(pool.Pool)
	if err := otherPool.Survey(ctx, cfg, candidates); err != nil {
		t.Fatal(err)
	}
	removedPool, _ := selection.New("sticky", p, candidates)
	removedPool.ConfigureSticky("username", true, time.Hour, 10)
	independent, _ := selection.New("sticky", otherPool, candidates)
	independent.ConfigureSticky("username", true, time.Hour, 10)
	removedID, err := get(removedPool, flow)
	if err != nil {
		t.Fatal(err)
	}
	otherFirst, err := get(independent, flow)
	if err != nil {
		t.Fatal(err)
	}
	otherSecond, err := get(independent, selection.Flow{Username: "bob"})
	if err != nil || otherSecond == otherFirst {
		t.Fatal("independent pool assignments", err)
	}
	var remaining []candidateroute.Candidate
	for _, c := range candidates {
		if c.ID() != removedID {
			remaining = append(remaining, c)
		}
	}
	if err := p.Survey(ctx, cfg, remaining); err != nil {
		t.Fatal(err)
	}
	if _, err := get(removedPool, flow); err == nil {
		t.Fatal("removed strict member bypassed")
	}
	if got, err := get(independent, flow); err != nil || got != otherFirst {
		t.Fatal("removal affected another pool", err)
	}
	if got, err := get(independent, selection.Flow{Username: "bob"}); err != nil || got != otherSecond {
		t.Fatal("other assignment changed", err)
	}

}
