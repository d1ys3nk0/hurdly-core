// Package pool qualifies imported candidates independently for each pool.
package pool

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/sagernet/sing-box/adapter"
)

type State string

const (
	Waiting  State = "waiting"
	Degraded State = "degraded"
	Ready    State = "ready"
)

type Candidate struct {
	Source            source.Candidate
	Route             *health.Route
	PreviouslyHealthy bool
}
type Config struct {
	Minimum, ActiveLimit, Parallel int
	Full                           bool
	SurveyTimeout                  time.Duration
	Profile                        health.Profile
	PreviouslyHealthy              map[string]bool
}
type Member struct {
	ID           string
	UDPAvailable bool
	Median       time.Duration
	// ProbeSuccesses and ProbeAttempts count all completed target rounds in the latest qualification.
	ProbeSuccesses, ProbeAttempts int
}
type Snapshot struct {
	Generation      uint64
	State           State
	Active, Reserve []Member
	Complete        bool
	ProbeCompleted  time.Time
	ProbeFailures   uint64
}
type evaluator func(context.Context, *health.Route, health.Profile) (health.Decision, error)

// freshEvaluator deliberately disables the monitor cache for admission.
func freshEvaluator(m *health.Monitor) evaluator {
	return func(ctx context.Context, r *health.Route, p health.Profile) (health.Decision, error) {
		return m.Evaluate(ctx, r, p, 0)
	}
}

type Pool struct {
	mu                                 sync.RWMutex
	snapshot                           Snapshot
	probeCompleted                     time.Time
	probeFailures                      uint64
	running                            bool
	udpEpoch                           uint64
	udpMu                              sync.Mutex
	udpWG                              sync.WaitGroup
	udpClosed                          bool
	udpNext                            uint64
	udpCancels                         map[uint64]context.CancelFunc
	routes                             map[string]*health.Route
	profile                            health.Profile
	history                            map[string][]time.Duration
	rankingEnabled                     bool
	rankingIncumbent                   string
	recoveryStarted, recoveryCompleted time.Time
	minimum, activeLimit               int
}

func (p *Pool) Snapshot() Snapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	s := p.snapshot
	s.ProbeCompleted = p.probeCompleted
	s.ProbeFailures = p.probeFailures
	if s.State == "" {
		s.State = Waiting
	}
	s.Active = append([]Member(nil), s.Active...)
	s.Reserve = append([]Member(nil), s.Reserve...)
	return s
}
func (p *Pool) publish(s Snapshot) {
	p.mu.Lock()
	s.Generation = p.snapshot.Generation + 1
	p.protectRankingIncumbent(&s, s.Complete)
	p.snapshot = s
	p.mu.Unlock()
}

// RecordProbe records completed measurements without retaining provider identities or errors.
func (p *Pool) RecordProbe(d health.Decision) {
	p.mu.Lock()
	defer p.mu.Unlock()
	completed := p.probeCompleted
	for _, target := range d.Results {
		for _, measurement := range target {
			if measurement.At.IsZero() || measurement.Duration <= 0 {
				continue
			}
			end := measurement.At.Add(measurement.Duration)
			if end.After(completed) {
				completed = end
			}
			if !measurement.OK {
				p.probeFailures++
			}
		}
	}
	p.probeCompleted = completed
}

// RecordCandidateProbe updates the rolling transfer median for a qualified member.
func (p *Pool) RecordCandidateProbe(id string, d health.Decision) {
	if !d.Eligible {
		return
	}
	var durations []time.Duration
	for _, target := range d.Results {
		for _, sample := range target {
			if sample.OK && sample.Duration > 0 {
				durations = append(durations, sample.Duration)
			}
		}
	}
	if len(durations) == 0 {
		return
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	sample := durations[len(durations)/2]
	if len(durations)%2 == 0 {
		lower := durations[len(durations)/2-1]
		sample = lower + (sample-lower)/2
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, group := range [][]Member{p.snapshot.Active, p.snapshot.Reserve} {
		for i := range group {
			m := &group[i]
			if m.ID != id {
				continue
			}
			if p.history == nil {
				p.history = make(map[string][]time.Duration)
			}
			h := append(p.history[id], sample)
			if len(h) > 5 {
				h = h[len(h)-5:]
			}
			p.history[id] = h
			sorted := append([]time.Duration(nil), h...)
			sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
			m.Median = sorted[len(sorted)/2]
			if len(sorted)%2 == 0 {
				lower := sorted[len(sorted)/2-1]
				m.Median = lower + (m.Median-lower)/2
			}
			m.ProbeSuccesses, m.ProbeAttempts = probeCounts(d)
			return
		}
	}
}

func (p *Pool) DynamicRanking() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.profile.DynamicRanking
}

func (p *Pool) DynamicRankingSwitchThresholdPercent() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.profile.DynamicRankingSwitchThresholdPercent
}

// RecoveryStarted marks the start of a bounded recovery cycle.
func (p *Pool) RecoveryStarted() { p.mu.Lock(); p.recoveryStarted = time.Now(); p.mu.Unlock() }

// RecoveryCompleted marks progress even when a cycle cannot find a healthy provider.
func (p *Pool) RecoveryCompleted() { p.mu.Lock(); p.recoveryCompleted = time.Now(); p.mu.Unlock() }

// RecoveryLive reports whether a recovery cycle has made timely progress.
func (p *Pool) RecoveryLive(limit time.Duration) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.recoveryStarted.IsZero() {
		return true
	}
	last := p.recoveryStarted
	if p.recoveryCompleted.After(last) {
		last = p.recoveryCompleted
	}
	return limit > 0 && time.Since(last) <= limit
}

// Round shares measurements among distinct pools in one survey wave.
type Round struct {
	mu      sync.Mutex
	pools   map[*Pool]bool
	monitor health.Monitor
}

func (r *Round) claim(p *Pool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pools == nil {
		r.pools = make(map[*Pool]bool)
	}
	if r.pools[p] || len(r.pools) >= 4096 {
		return errors.New("pool already surveyed in round")
	}
	r.pools[p] = true
	return nil
}

// Survey is synchronous; callers may run different pools concurrently. Each invocation
// retains still-present, previously qualified members during a repeat survey.
func (p *Pool) Survey(ctx context.Context, c Config, bound []candidateroute.Candidate) error {
	return p.SurveyRound(ctx, c, bound, new(Round))
}

// SurveyRound allows distinct pools to share fresh measurements in one wave.
// SurveyWithUDPContext separates the bounded TCP survey operation from the
// lifetime of asynchronous UDP qualification. Cancel udpCtx when the owning
// runtime or candidate generation is retired.
func (p *Pool) SurveyWithUDPContext(ctx, udpCtx context.Context, c Config, bound []candidateroute.Candidate) error {
	if udpCtx == nil {
		return errors.New("missing UDP context")
	}
	return p.surveyRound(ctx, udpCtx, c, bound, new(Round))
}

func (p *Pool) SurveyRound(ctx context.Context, c Config, bound []candidateroute.Candidate, round *Round) error {
	return p.surveyRound(ctx, ctx, c, bound, round)
}

func (p *Pool) surveyRound(ctx, udpCtx context.Context, c Config, bound []candidateroute.Candidate, round *Round) error {
	if c.Profile.UDP != nil {
		udp := *c.Profile.UDP
		c.Profile.UDP = &udp
	}
	c.Profile.Targets = append([]health.Target(nil), c.Profile.Targets...)
	if round == nil {
		return errors.New("missing round")
	}
	if err := round.claim(p); err != nil {
		return err
	}
	candidates := make([]Candidate, len(bound))
	lookup := make(map[*health.Route]candidateroute.Candidate, len(bound))
	for i, b := range bound {
		if !b.Open() || (i > 0 && !b.SameBatch(bound[0])) {
			return errors.New("invalid or closed candidate batch")
		}
		candidates[i] = Candidate{Source: source.Candidate{ID: b.ID()}, Route: b.Route(), PreviouslyHealthy: c.PreviouslyHealthy[b.ID()]}
		lookup[b.Route()] = b
	}
	err := p.survey(ctx, c, candidates, func(ctx context.Context, r *health.Route, profile health.Profile) (health.Decision, error) {
		profile.UDP = nil
		return lookup[r].Evaluate(ctx, profile, &round.monitor)
	})
	if err != nil || c.Profile.UDP == nil {
		return err
	}
	p.mu.RLock()
	if p.running || !reflect.DeepEqual(p.profile, c.Profile) {
		p.mu.RUnlock()
		return nil
	}
	epoch := p.udpEpoch
	p.mu.RUnlock()
	for _, candidate := range bound {
		candidate := candidate
		p.launchUDP(udpCtx, c, candidate, epoch)
	}
	return nil
}

func (p *Pool) survey(ctx context.Context, c Config, candidates []Candidate, evaluate evaluator) error {
	c.Profile.Targets = append([]health.Target(nil), c.Profile.Targets...)
	if c.Profile.UDP != nil {
		udp := *c.Profile.UDP
		c.Profile.UDP = &udp
	}
	if c.Minimum < 1 || c.ActiveLimit < c.Minimum || c.Parallel < 1 || c.Parallel > 100 || c.SurveyTimeout <= 0 || evaluate == nil || health.ValidateProfile(c.Profile) != nil || len(candidates) > 4096 {
		return errors.New("invalid pool configuration")
	}
	seen := map[string]bool{}
	for _, n := range candidates {
		if n.Source.ID == "" || n.Route == nil || seen[n.Source.ID] {
			return errors.New("invalid candidate")
		}
		seen[n.Source.ID] = true
	}
	// A pool has one survey at a time; reject overlaps rather than publish stale results.
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return errors.New("survey already running")
	}
	p.running = true
	p.udpEpoch++
	old := append(append([]Member(nil), p.snapshot.Active...), p.snapshot.Reserve...)
	retained := map[string]Member{}
	sameProfile := reflect.DeepEqual(p.profile, c.Profile)
	if !sameProfile {
		// Invalidate prior eligibility before starting any new probe.
		p.snapshot = Snapshot{Generation: p.snapshot.Generation + 1, State: Waiting}
		p.history = nil
	}
	if sameProfile {
		for _, m := range old {
			for _, n := range candidates {
				if m.ID == n.Source.ID && p.routes[m.ID] == n.Route {
					m.UDPAvailable = false
					retained[m.ID] = m
				}
			}
		}
	}
	p.routes = make(map[string]*health.Route, len(candidates))
	for _, n := range candidates {
		p.routes[n.Source.ID] = n.Route
	}
	p.profile = c.Profile
	p.minimum, p.activeLimit = c.Minimum, c.ActiveLimit
	p.mu.Unlock()
	defer func() { p.mu.Lock(); p.running = false; p.mu.Unlock() }()
	ordered := append([]Candidate(nil), candidates...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].PreviouslyHealthy != ordered[j].PreviouslyHealthy {
			return ordered[i].PreviouslyHealthy
		}
		return ordered[i].Source.ID < ordered[j].Source.ID
	})
	ctx, cancel := context.WithTimeout(ctx, c.SurveyTimeout)
	defer cancel()
	type result struct {
		member   Member
		id       string
		eligible bool
	}
	jobs := make(chan Candidate)
	results := make(chan result, c.Parallel)
	members := []Member{}
	completed := 0
	publish := func(complete bool) {
		sort.Slice(members, func(i, j int) bool {
			return faster(members[i], members[j])
		})
		shown := members
		if !complete {
			shown = make([]Member, 0, len(retained)+len(members))
			for _, m := range retained {
				shown = append(shown, m)
			}
			if !c.Full {
				for _, m := range members {
					if _, ok := retained[m.ID]; !ok {
						shown = append(shown, m)
					}
				}
			}
			sort.Slice(shown, func(i, j int) bool {
				return faster(shown[i], shown[j])
			})
		}
		s := Snapshot{State: Waiting, Complete: complete}
		if len(shown) >= c.Minimum {
			s.State = Ready
			end := min(len(shown), c.ActiveLimit)
			s.Active = append([]Member(nil), shown[:end]...)
			s.Reserve = append([]Member(nil), shown[end:]...)
		} else if complete {
			s.State = Degraded
		}
		p.publish(s)
	}
	publish(false)

	// Probes may complete immediately. Expose the retained set before starting them.
	var wg sync.WaitGroup
	for i := 0; i < c.Parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range jobs {
				d, e := evaluate(ctx, n.Route, c.Profile)
				p.RecordProbe(d)
				var durations []time.Duration
				if e == nil && d.Eligible {
					for _, target := range d.Results {
						for _, v := range target {
							if v.OK {
								durations = append(durations, v.Duration)
							}
						}
					}
				}
				if len(durations) > 0 {
					sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
					median := durations[len(durations)/2]
					if len(durations)%2 == 0 {
						a, b := durations[len(durations)/2-1], median
						median = a + (b-a)/2
					}
					successes, attempts := probeCounts(d)
					results <- result{member: Member{ID: n.Source.ID, UDPAvailable: d.UDPAvailable, Median: median, ProbeSuccesses: successes, ProbeAttempts: attempts}, id: n.Source.ID, eligible: true}
				} else {
					results <- result{id: n.Source.ID}
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, n := range ordered {
			select {
			case jobs <- n:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { wg.Wait(); close(results) }()
	for r := range results {
		completed++
		if !c.Full || !r.eligible {
			delete(retained, r.id)
		}
		if r.eligible {
			members = append(members, r.member)
		}
		publish(false)
	}
	complete := completed == len(candidates) && ctx.Err() == nil
	publish(complete)
	if ctx.Err() != nil {
		p.mu.Lock()
		p.snapshot.State = Degraded
		p.mu.Unlock()
		return ctx.Err()
	}
	return nil
}

// probeCounts includes required and optional targets from the same completed evaluation.
func probeCounts(d health.Decision) (successes, attempts int) {
	for _, target := range d.Results {
		for _, measurement := range target {
			attempts++
			if measurement.OK {
				successes++
			}
		}
	}
	return
}

// qualifyUDP publishes separately from TCP admission; a stale result cannot
// authorize a member in a newer survey or a different candidate generation.
func (p *Pool) qualifyUDP(parent context.Context, c Config, candidate candidateroute.Candidate, epoch uint64) {
	ctx, cancel := context.WithTimeout(parent, c.SurveyTimeout)
	defer cancel()
	successes := 0
	err := candidate.WithOutbound(func(_ adapter.Outbound) {
		for i := 0; i < c.Profile.Rounds && ctx.Err() == nil; i++ {
			probe := c.Profile.UDP
			if candidate.Route().UDP(ctx, probe.Address, []byte(probe.Request), []byte(probe.Expected), probe.Timeout) == nil {
				successes++
			}
		}
	})
	if err != nil || ctx.Err() != nil || successes < c.Profile.Successes {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running || p.udpEpoch != epoch || !reflect.DeepEqual(p.profile, c.Profile) || p.routes[candidate.ID()] != candidate.Route() || !candidate.Open() {
		return
	}
	for _, members := range [][]Member{p.snapshot.Active, p.snapshot.Reserve} {
		for i := range members {
			if members[i].ID == candidate.ID() {
				members[i].UDPAvailable = true
				p.snapshot.Generation++
				return
			}
		}
	}
}

// CloseUDP prevents further probe registration, cancels and joins all probes.
// Call before closing the candidate batch. It is safe to call more than once.
func (p *Pool) CloseUDP() {
	p.udpMu.Lock()
	p.udpClosed = true
	for _, cancel := range p.udpCancels {
		cancel()
	}
	p.udpMu.Unlock()
	p.udpWG.Wait()
}

func (p *Pool) launchUDP(parent context.Context, c Config, candidate candidateroute.Candidate, epoch uint64) {
	p.udpMu.Lock()
	if p.udpClosed {
		p.udpMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	p.udpNext++
	id := p.udpNext
	if p.udpCancels == nil {
		p.udpCancels = make(map[uint64]context.CancelFunc)
	}
	p.udpCancels[id] = cancel
	p.udpWG.Add(1)
	p.udpMu.Unlock()
	go func() {
		defer p.udpWG.Done()
		defer func() { p.udpMu.Lock(); delete(p.udpCancels, id); p.udpMu.Unlock(); cancel() }()
		p.qualifyUDP(ctx, c, candidate, epoch)
	}()
}
