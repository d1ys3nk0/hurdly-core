package selection_test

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
	"github.com/d1ys3nk0/hurdly-core/app/internal/selection"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestQualifiedRotationAndManualPin(t *testing.T) {
	var fail atomic.Bool
	exit := func() *httptest.Server {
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
			if fail.Load() {
				fmt.Fprint(c, "HTTP/1.1 503 Unavailable\r\nContent-Length: 1\r\n\r\nx")
			} else {
				fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
			}
		}))
	}
	a, b := exit(), exit()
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
	profile := health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://example.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}
	p := new(pool.Pool)
	cfg := pool.Config{Minimum: 1, ActiveLimit: 2, Parallel: 2, SurveyTimeout: time.Second, Profile: profile}
	if err = p.Survey(ctx, cfg, candidates); err != nil {
		t.Fatal(err)
	}
	{
		rankedPool := new(pool.Pool)
		cfg.Profile.DynamicRanking = true
		cfg.Profile.DynamicRankingSwitchThresholdPercent = 50
		if err := rankedPool.Survey(ctx, cfg, candidates); err != nil {
			t.Fatal(err)
		}
		ranked, err := selection.New("fastest", rankedPool, candidates)
		if err != nil {
			t.Fatal(err)
		}
		incumbent, err := ranked.Select()
		if err != nil {
			t.Fatal(err)
		}
		challenger := candidates[0]
		if challenger.ID() == incumbent.ID() {
			challenger = candidates[1]
		}
		record := func(id string, ms int) {
			d := health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: time.Duration(ms) * time.Millisecond}}}}
			for i := 0; i < 5; i++ {
				rankedPool.RecordCandidateProbe(id, d)
			}
		}
		record(incumbent.ID(), 600)
		for _, ms := range []int{301, 300} {
			record(challenger.ID(), ms)
			got, err := ranked.Select()
			if err != nil || got.ID() != incumbent.ID() {
				t.Fatalf("%dms should retain incumbent: %v", ms, err)
			}
		}
		refreshed, err := selection.New("fastest", rankedPool, candidates)
		if err != nil {
			t.Fatal(err)
		}
		if err := refreshed.InheritState(ranked); err != nil {
			t.Fatal(err)
		}
		got, err := refreshed.Select()
		if err != nil || got.ID() != incumbent.ID() {
			t.Fatal("refresh lost incumbent")
		}
		record(challenger.ID(), 299)
		got, err = refreshed.Select()
		if err != nil || got.ID() != challenger.ID() {
			t.Fatal("299ms should switch")
		}
		// 601ns has a half-duration boundary of 300.5ns: 301 retains,
		// while 300 is strictly below the threshold.
		odd, err := selection.New("fastest", rankedPool, candidates)
		if err != nil {
			t.Fatal(err)
		}
		if err := odd.InheritState(refreshed); err != nil {
			t.Fatal(err)
		}
		recordDuration := func(id string, d time.Duration) {
			for i := 0; i < 5; i++ {
				rankedPool.RecordCandidateProbe(id, health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: d}}}})
			}
		}
		recordDuration(challenger.ID(), 601*time.Nanosecond)
		recordDuration(incumbent.ID(), 301*time.Nanosecond)
		if got, err := odd.Select(); err != nil || got.ID() != challenger.ID() {
			t.Fatal("301ns should retain a 601ns incumbent")
		}
		recordDuration(incumbent.ID(), 300*time.Nanosecond)
		if got, err := odd.Select(); err != nil || got.ID() != incumbent.ID() {
			t.Fatal("300ns should replace a 601ns incumbent")
		}
		record(challenger.ID(), 299)
		median, switches, ok := refreshed.RankingStats()
		if !ok || median != 299*time.Millisecond || switches != 1 {
			t.Fatalf("ranking stats: median=%v switches=%d available=%v", median, switches, ok)
		}

	}
	failover, err := selection.New("failover", p, candidates)
	if err != nil {
		t.Fatal(err)
	}
	first, err := failover.Select()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		current, err := failover.Select()
		if err != nil || current.ID() != first.ID() {
			t.Fatal("healthy failover exit changed")
		}
	}
	fastest, err := selection.New("fastest", p, candidates)
	if err != nil {
		t.Fatal(err)
	}
	best, err := fastest.Select()
	if err != nil || best.ID() != p.Snapshot().Active[0].ID {
		t.Fatal("fastest did not select measured winner")
	}
	rr, err := selection.New("round-robin", p, candidates)
	if err != nil {
		t.Fatal(err)
	}
	x, err := rr.Select()
	if err != nil {
		t.Fatal(err)
	}
	y, err := rr.Select()
	if err != nil {
		t.Fatal(err)
	}
	z, err := rr.Select()
	if err != nil {
		t.Fatal(err)
	}
	if x.ID() == y.ID() || x.ID() != z.ID() {
		t.Fatal("rotation did not cycle over both eligible candidates")
	}
	least, err := selection.New("least-connections", p, candidates)
	if err != nil {
		t.Fatal(err)
	}
	firstLease, releaseFirst, err := least.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	otherPool := new(pool.Pool)
	if err := otherPool.Survey(ctx, cfg, candidates); err != nil {
		t.Fatal(err)
	}
	other, err := selection.New("least-connections", otherPool, candidates)
	if err != nil {
		t.Fatal(err)
	}
	isolated, releaseIsolated, err := other.Acquire()
	if err != nil || isolated.ID() != firstLease.ID() {
		t.Fatal("load leaked between pools sharing candidates")
	}
	releaseIsolated()
	secondLease, releaseSecond, err := least.Acquire()
	if err != nil || firstLease.ID() == secondLease.ID() {
		t.Fatal("occupied exit was not avoided")
	}
	releaseFirst()
	releaseFirst()
	thirdLease, releaseThird, err := least.Acquire()
	if err != nil || thirdLease.ID() != firstLease.ID() {
		t.Fatal("released exit was not reused")
	}
	releaseSecond()
	releaseThird()
	manual, err := selection.New("manual", p, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = manual.Select(); err == nil {
		t.Fatal("manual must start blocked")
	}
	if err = manual.Pin(ctx, x.ID()); err != nil {
		t.Fatal(err)
	}
	fail.Store(true)
	if err = manual.Pin(ctx, y.ID()); err == nil {
		t.Fatal("failed verification accepted")
	}
	got, err := manual.Select()
	if err != nil || got.ID() != x.ID() {
		t.Fatal("failed pin changed prior selection")
	}
	if err = p.Survey(ctx, cfg, candidates); err != nil {
		t.Fatal(err)
	}
	if _, err = manual.Select(); err == nil {
		t.Fatal("unavailable pin must block")
	}
}
