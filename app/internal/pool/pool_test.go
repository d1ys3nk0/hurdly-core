package pool

import (
	"bufio"
	"context"
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func profile() health.Profile {
	return health.Profile{Name: "test", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://example.test", Status: 200, Bytes: 1, Timeout: time.Second}}}}
}
func TestProgressiveAndFullAreIndependent(t *testing.T) {
	c := Config{Minimum: 1, ActiveLimit: 1, Parallel: 2, SurveyTimeout: time.Second, Profile: profile()}
	slow := make(chan struct{})
	started := make(chan struct{}, 2)
	r1, r2 := new(health.Route), new(health.Route)
	candidates := []Candidate{{Source: source.Candidate{ID: "a"}, Route: r1}, {Source: source.Candidate{ID: "b"}, Route: r2}}
	eval := func(ctx context.Context, r *health.Route, _ health.Profile) (health.Decision, error) {
		if r == r2 {
			started <- struct{}{}
			select {
			case <-slow:
			case <-ctx.Done():
				return health.Decision{}, ctx.Err()
			}
		}
		return health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: time.Millisecond}}}}, nil
	}
	var progressive, full Pool
	done := make(chan error, 2)
	progressiveConfig := c
	go func() { done <- progressive.survey(context.Background(), progressiveConfig, candidates, eval) }()
	c.Full = true
	go func() { done <- full.survey(context.Background(), c, candidates, eval) }()
	<-started
	<-started
	deadline := time.Now().Add(time.Second)
	for progressive.Snapshot().State != Ready && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s := progressive.Snapshot(); s.State != Ready || s.Complete || len(s.Active) != 1 {
		t.Fatalf("progressive: %+v", s)
	}
	if s := full.Snapshot(); s.State != Waiting || len(s.Active) != 0 {
		t.Fatalf("full: %+v", s)
	}
	close(slow)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	s := full.Snapshot()
	if !s.Complete || s.State != Ready || s.Active[0].ID != "a" || len(s.Reserve) != 1 || s.Reserve[0].ID != "b" {
		t.Fatalf("ranking: %+v", s)
	}
}

type fixtureOutbound struct {
	adapter.Outbound
	calls     atomic.Int32
	failAfter int32
}

func (f *fixtureOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	call := f.calls.Add(1)
	client, server := net.Pipe()
	go func() {
		defer server.Close()
		req, err := http.ReadRequest(bufio.NewReader(server))
		if err == nil {
			req.Body.Close()
			status := "200 OK"
			if f.failAfter > 0 && call > f.failAfter {
				status = "503 Unavailable"
			}
			_, _ = io.WriteString(server, "HTTP/1.1 "+status+"\r\nContent-Length: 1\r\n\r\nx")
		}
	}()
	return client, nil
}
func TestImportedCandidateUsesFreshHealthMeasurements(t *testing.T) {
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "fixture", Data: []byte("http://fixture.test:8080")}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	out := new(fixtureOutbound)
	route, err := health.NewRoute(out)
	if err != nil {
		t.Fatal(err)
	}
	monitor := new(health.Monitor)
	p := profile()
	p.Rounds = 2
	p.Successes = 2
	// Seed the monitor cache, then require a fresh transfer for both rounds.
	if _, err = monitor.Evaluate(context.Background(), route, p, time.Hour); err != nil {
		t.Fatal(err)
	}
	pool := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: p}
	if err = pool.survey(context.Background(), cfg, []Candidate{{Source: nodes[0], Route: route}}, freshEvaluator(monitor)); err != nil {
		t.Fatal(err)
	}
	if out.calls.Load() != 4 || pool.Snapshot().State != Ready || pool.Snapshot().Active[0].ID != nodes[0].ID {
		t.Fatalf("calls=%d snapshot=%+v", out.calls.Load(), pool.Snapshot())
	}
}

func TestBoundedRankingAndDegraded(t *testing.T) {
	p := new(Pool)
	cfg := Config{Minimum: 2, ActiveLimit: 2, Parallel: 2, SurveyTimeout: time.Second, Profile: profile()}
	routes := []*health.Route{new(health.Route), new(health.Route), new(health.Route), new(health.Route)}
	nodes := make([]Candidate, len(routes))
	for i, r := range routes {
		nodes[i] = Candidate{Source: source.Candidate{ID: string(rune('a' + i))}, Route: r}
	}
	var active, peak atomic.Int32
	eval := func(ctx context.Context, r *health.Route, _ health.Profile) (health.Decision, error) {
		n := active.Add(1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		defer active.Add(-1)
		time.Sleep(time.Millisecond)
		i := 0
		for routes[i] != r {
			i++
		}
		if i == 3 {
			return health.Decision{Eligible: false}, nil
		}
		values := [][]time.Duration{{9, 1, 5}, {4, 4, 4}, {2, 2, 2}}[i]
		ms := make([]health.Measurement, 3)
		for j, v := range values {
			ms[j] = health.Measurement{OK: true, Duration: v * time.Millisecond}
		}
		return health.Decision{Eligible: true, Results: [][]health.Measurement{ms}}, nil
	}
	if err := p.survey(context.Background(), cfg, nodes, eval); err != nil {
		t.Fatal(err)
	}
	s := p.Snapshot()
	if peak.Load() > 2 || s.State != Ready || len(s.Active) != 2 || s.Active[0].ID != "c" || s.Active[1].ID != "b" || len(s.Reserve) != 1 || s.Reserve[0].ID != "a" {
		t.Fatalf("peak=%d snapshot=%+v", peak.Load(), s)
	}
	if err := p.survey(context.Background(), cfg, nil, eval); err != nil {
		t.Fatal(err)
	}
	if s = p.Snapshot(); s.State != Degraded || !s.Complete || len(s.Active) != 0 {
		t.Fatalf("empty: %+v", s)
	}
}

func TestMinimumSuccessesAndPriority(t *testing.T) {
	out := &fixtureOutbound{failAfter: 1}
	route, err := health.NewRoute(out)
	if err != nil {
		t.Fatal(err)
	}
	p := profile()
	p.Rounds = 3
	p.Successes = 2
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: p}
	pool := new(Pool)
	if err = pool.survey(context.Background(), cfg, []Candidate{{Source: source.Candidate{ID: "a"}, Route: route}}, freshEvaluator(new(health.Monitor))); err != nil {
		t.Fatal(err)
	}
	if s := pool.Snapshot(); s.State != Degraded || len(s.Active) != 0 || out.calls.Load() != 3 {
		t.Fatalf("threshold: calls=%d %+v", out.calls.Load(), s)
	}
	first, second := new(health.Route), new(health.Route)
	order := []*health.Route{}
	nodes := []Candidate{{Source: source.Candidate{ID: "a"}, Route: first}, {Source: source.Candidate{ID: "z"}, Route: second, PreviouslyHealthy: true}}
	eval := func(ctx context.Context, r *health.Route, _ health.Profile) (health.Decision, error) {
		order = append(order, r)
		return health.Decision{}, nil
	}
	if err = pool.survey(context.Background(), cfg, nodes, eval); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != second || pool.Snapshot().State != Degraded {
		t.Fatalf("priority or cached admission: %+v", pool.Snapshot())
	}
}
func TestIncompleteFullSurveyDoesNotAdmit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, Full: true, SurveyTimeout: time.Second, Profile: profile()}
	nodes := []Candidate{{Source: source.Candidate{ID: "a"}, Route: new(health.Route)}, {Source: source.Candidate{ID: "b"}, Route: new(health.Route)}}
	eval := func(ctx context.Context, r *health.Route, _ health.Profile) (health.Decision, error) {
		cancel()
		return health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: time.Millisecond}}}}, nil
	}
	_ = p.survey(ctx, cfg, nodes, eval)
	s := p.Snapshot()
	if s.State != Degraded || s.Complete || len(s.Active) != 0 {
		t.Fatalf("incomplete: %+v", s)
	}
}

func TestUnsurveyedPoolIsWaiting(t *testing.T) {
	if s := new(Pool).Snapshot(); s.State != Waiting || s.Complete || len(s.Active) != 0 {
		t.Fatalf("initial: %+v", s)
	}
}

func TestRepeatSurveyRetainsAndRemoves(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprint(full), func(t *testing.T) {
			p := new(Pool)
			cfg := Config{Minimum: 1, ActiveLimit: 2, Parallel: 1, Full: full, SurveyTimeout: time.Second, Profile: profile()}
			a, b := new(health.Route), new(health.Route)
			nodes := []Candidate{{Source: source.Candidate{ID: "a"}, Route: a}, {Source: source.Candidate{ID: "b"}, Route: b}}
			success := func(context.Context, *health.Route, health.Profile) (health.Decision, error) {
				return health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: time.Millisecond}}}}, nil
			}
			if err := p.survey(context.Background(), cfg, nodes, success); err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- p.survey(context.Background(), cfg, nodes[:1], func(ctx context.Context, r *health.Route, pr health.Profile) (health.Decision, error) {
					close(entered)
					<-release
					return success(ctx, r, pr)
				})
			}()
			<-entered
			s := p.Snapshot()
			if s.State != Ready || s.Complete || len(s.Active) != 1 || s.Active[0].ID != "a" {
				t.Fatalf("repeat: %+v", s)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProfileMutationDoesNotRetainOldQualification(t *testing.T) {
	p := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
	n := []Candidate{{Source: source.Candidate{ID: "a"}, Route: new(health.Route)}}
	ok := func(context.Context, *health.Route, health.Profile) (health.Decision, error) {
		return health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: time.Millisecond}}}}, nil
	}
	if err := p.survey(context.Background(), cfg, n, ok); err != nil {
		t.Fatal(err)
	}
	cfg.Profile.Targets[0].Probe.Bytes = 2
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.survey(context.Background(), cfg, n, func(context.Context, *health.Route, health.Profile) (health.Decision, error) {
			close(started)
			<-release
			return health.Decision{}, nil
		})
	}()
	<-started
	if s := p.Snapshot(); s.State == Ready {
		t.Errorf("changed profile retained old qualification: %+v", s)
	}
	close(release)
	<-done
}

type timedOutbound struct {
	adapter.Outbound
	delays []time.Duration
	calls  atomic.Int32
}

func (f *timedOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	i := int(f.calls.Add(1)) - 1
	client, server := net.Pipe()
	go func() {
		defer server.Close()
		req, err := http.ReadRequest(bufio.NewReader(server))
		if err == nil {
			req.Body.Close()
			time.Sleep(f.delays[i])
			_, _ = io.WriteString(server, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
		}
	}()
	return client, nil
}
func TestRealHealthMultiRoundMedianRanking(t *testing.T) {
	a, b := &timedOutbound{delays: []time.Duration{5 * time.Millisecond, 80 * time.Millisecond, 5 * time.Millisecond}}, &timedOutbound{delays: []time.Duration{35 * time.Millisecond, 35 * time.Millisecond, 35 * time.Millisecond}}
	ra, _ := health.NewRoute(a)
	rb, _ := health.NewRoute(b)
	pr := profile()
	pr.Rounds = 3
	pr.Successes = 3
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 2, SurveyTimeout: 2 * time.Second, Profile: pr}
	p := new(Pool)
	nodes := []Candidate{{Source: source.Candidate{ID: "a"}, Route: ra}, {Source: source.Candidate{ID: "b"}, Route: rb}}
	if err := p.survey(context.Background(), cfg, nodes, freshEvaluator(new(health.Monitor))); err != nil {
		t.Fatal(err)
	}
	s := p.Snapshot()
	if s.State != Ready || len(s.Active) != 1 || s.Active[0].ID != "a" || len(s.Reserve) != 1 || s.Reserve[0].ID != "b" || s.Active[0].ProbeSuccesses != 3 || s.Active[0].ProbeAttempts != 3 || a.calls.Load() != 3 || b.calls.Load() != 3 {
		t.Fatalf("actual health median: %+v calls %d %d", s, a.calls.Load(), b.calls.Load())
	}
}

func TestBoundBatchSharesFreshMeasurementsAcrossPools(t *testing.T) {
	var hits [2]atomic.Int32
	var failing atomic.Bool
	proxy := func(i int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "CONNECT" {
				http.Error(w, "CONNECT", 400)
				return
			}
			hits[i].Add(1)
			c, b, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, e := http.ReadRequest(bufio.NewReader(b))
			if e == nil {
				req.Body.Close()
				status := "200 OK"
				if failing.Load() {
					status = "503 Unavailable"
				}
				fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
			}
		}))
	}
	a, b := proxy(0), proxy(1)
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
	candidates := batch.Candidates()
	pr := profile()
	pr.Rounds = 3
	pr.Successes = 2
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 2, SurveyTimeout: time.Second, Profile: pr}
	cfg2 := cfg
	cfg2.Profile.Successes = 3
	var p1, p2 Pool
	wave := new(Round)
	done := make(chan error, 2)
	go func() { done <- p1.SurveyRound(context.Background(), cfg, candidates, wave) }()
	go func() { done <- p2.SurveyRound(context.Background(), cfg2, candidates, wave) }()
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if p1.Snapshot().State != Ready || p2.Snapshot().State != Ready || hits[0].Load() != 3 || hits[1].Load() != 3 {
		t.Fatalf("pool states %+v %+v hits %d %d", p1.Snapshot(), p2.Snapshot(), hits[0].Load(), hits[1].Load())
	}
	if err := p1.SurveyRound(context.Background(), cfg, candidates, wave); err == nil {
		t.Fatal("pool reused wave")
	}
	failing.Store(true)
	if err := p1.Survey(context.Background(), cfg, candidates); err != nil {
		t.Fatal(err)
	}
	if s := p1.Snapshot(); s.State != Degraded || len(s.Active) != 0 || hits[0].Load() != 6 || hits[1].Load() != 6 {
		t.Fatalf("repeat admitted stale success: %+v hits %d %d", s, hits[0].Load(), hits[1].Load())
	}
	failing.Store(false)
	if err := batch.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p1.Survey(context.Background(), cfg, candidates); err == nil {
		t.Fatal("closed batch admitted")
	}
	second, err := candidateroute.New(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := p1.Survey(context.Background(), cfg, second.Candidates()); err != nil {
		t.Fatal(err)
	}
	if hits[0].Load() != 9 || hits[1].Load() != 9 {
		t.Fatalf("old batch reused: %d %d", hits[0].Load(), hits[1].Load())
	}
}

func TestProbeCompletionUsesMeasurementTime(t *testing.T) {
	p := new(Pool)
	start := time.Now().Add(-time.Minute).Round(0)
	decision := health.Decision{Results: [][]health.Measurement{{{At: start, Duration: time.Second, OK: false}}}}
	p.RecordProbe(decision)
	first := p.Snapshot()
	if !first.ProbeCompleted.Equal(start.Add(time.Second)) || first.ProbeFailures != 1 {
		t.Fatalf("first: %+v", first)
	}
	p.RecordProbe(decision)
	p.RecordProbe(health.Decision{Results: [][]health.Measurement{{{}}}})
	later := p.Snapshot()
	if !later.ProbeCompleted.Equal(first.ProbeCompleted) || later.ProbeFailures != 2 {
		t.Fatalf("shared or incomplete measurement: %+v", later)
	}
}

func TestRecentCandidateMeasurementsUpdateMedian(t *testing.T) {
	p := &Pool{snapshot: Snapshot{Generation: 1, Active: []Member{{ID: "a", Median: 9 * time.Second}}}}
	for _, duration := range []time.Duration{time.Second, 3 * time.Second} {
		p.RecordCandidateProbe("a", health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: duration}}}})
	}
	if got := p.Snapshot().Active[0].Median; got != 2*time.Second {
		t.Fatalf("even sample median = %v, want 2s", got)
	}
	p = &Pool{snapshot: Snapshot{Generation: 1, Active: []Member{{ID: "a", Median: 9 * time.Second}}}}
	for _, duration := range []time.Duration{time.Second, 3 * time.Second, 2 * time.Second} {
		p.RecordCandidateProbe("a", health.Decision{Eligible: true, Results: [][]health.Measurement{{{OK: true, Duration: duration, At: time.Now()}}}})
	}
	if got := p.Snapshot().Active[0].Median; got != 2*time.Second {
		t.Fatalf("got median %v", got)
	}
}

func TestRecoveryProgressLiveness(t *testing.T) {
	p := new(Pool)
	if !p.RecoveryLive(time.Second) {
		t.Fatal("unstarted recovery must not block startup")
	}
	p.RecoveryStarted()
	if !p.RecoveryLive(time.Second) {
		t.Fatal("active recovery should be live")
	}
	p.mu.Lock()
	p.recoveryStarted = time.Now().Add(-2 * time.Second)
	p.mu.Unlock()
	if p.RecoveryLive(time.Second) {
		t.Fatal("stalled recovery remained live")
	}
	p.RecoveryCompleted()
	if !p.RecoveryLive(time.Second) {
		t.Fatal("completed recovery should be live")
	}
}
