package pool

import (
	"context"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/sagernet/sing-box/adapter"
)

type UDPStatus struct {
	ID, Method, State, Reason string
	Failures                  int
	LastSuccess, Expires      time.Time
	Latency                   time.Duration
	Successes, Attempts       int
}

type UDPProviderStatus struct {
	ID, Method, State string
}

func (s UDPStatus) at(now time.Time) UDPStatus {
	if !s.Expires.IsZero() && !now.Before(s.Expires) {
		s.State, s.Reason = "excluded", "expired"
	}
	return s
}

func (s UDPStatus) eligible(now time.Time) bool {
	s = s.at(now)
	return s.State == "qualified" || s.State == "degraded"
}

func (s UDPStatus) member() Member {
	return Member{ID: s.ID, UDPAvailable: true, Median: s.Latency, ProbeSuccesses: s.Successes, ProbeAttempts: s.Attempts}
}

func (p *Pool) udpActiveLocked(now time.Time) []Member {
	out := make([]Member, 0, min(p.activeLimit, len(p.udpMembers)))
	for _, m := range p.udpMembers {
		if p.udpStatuses[m.ID].eligible(now) {
			out = append(out, m)
			if len(out) == p.activeLimit {
				break
			}
		}
	}
	return out
}

// WaitForQualification accepts either transport for candidate inventory publication.
func (p *Pool) WaitForQualification(ctx context.Context) bool {
	s := p.Snapshot()
	if len(s.Active) > 0 || len(s.UDPActive) > 0 {
		return true
	}
	p.mu.RLock()
	initial := p.udpInitial
	p.mu.RUnlock()
	if initial == nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-initial:
		s := p.Snapshot()
		return len(s.Active) > 0 || len(s.UDPActive) > 0
	}
}

var udpProbeSlots = make(chan struct{}, 16)

func isAutoUDP(probe *health.UDPProbe) bool { return probe != nil && probe.Mode == "auto" }

func (p *Pool) startUDP(parent context.Context, c Config, bound []candidateroute.Candidate, epoch uint64) {
	p.udpMu.Lock()
	defer p.udpMu.Unlock()
	if p.udpClosed {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch != p.udpEpoch || (p.udpInitial != nil && p.udpContext.Err() == nil) {
		return
	}
	if p.udpCancel != nil {
		p.udpCancel()
	}
	if c.Profile.UDP == nil || len(bound) == 0 {
		return
	}

	ctx, cancel := context.WithCancel(parent)
	p.udpCancel = cancel
	p.udpContext = ctx
	initial := make(chan struct{})
	p.udpInitial = initial
	p.udpWG.Add(1)
	go func() {
		defer p.udpWG.Done()
		defer cancel()
		ready := sync.OnceFunc(func() { close(initial) })
		for {
			start := time.Now()
			p.surveyUDP(ctx, c, bound, epoch, ready)
			ready()
			if ctx.Err() != nil {
				return
			}
			interval := c.Profile.UDP.EffectiveInterval()
			jitter := max(interval/10, time.Nanosecond)
			delay := max(interval-time.Since(start), jitter) + rand.N(jitter)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
}

// CloseUDP prevents further probe registration, cancels and joins all probes.
func (p *Pool) CloseUDP() {
	p.udpMu.Lock()
	p.udpClosed = true
	if p.udpCancel != nil {
		p.udpCancel()
	}
	p.udpMu.Unlock()
	p.udpWG.Wait()
}

type udpResult struct {
	id          string
	unsupported bool
	decision    health.Decision
}

func (p *Pool) surveyUDP(ctx context.Context, c Config, bound []candidateroute.Candidate, epoch uint64, ready func()) {
	results := make([]udpResult, len(bound))
	var wg sync.WaitGroup
	jobs := make(chan int)
	for range min(c.Parallel, len(bound)) {
		wg.Go(func() {
			for i := range jobs {
				select {
				case udpProbeSlots <- struct{}{}:
				case <-ctx.Done():
					return
				}
				result := probeCandidateUDP(ctx, c, bound[i])
				<-udpProbeSlots
				results[i] = result
				if result.decision.UDPAvailable {
					p.publishUDPAdmission(ctx, c.Profile.UDP, epoch, result)
					ready()
				}
			}
		})
	}
schedule:
	for i := range bound {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break schedule
		}
	}
	close(jobs)
	wg.Wait()
	if ctx.Err() != nil {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.udpEpoch != epoch || ctx.Err() != nil {
		return
	}
	p.applyUDPResults(c.Profile.UDP, results, time.Now())
}

// Publish successes as they arrive so a slow tail cannot delay the first usable
// route. Failures wait for same-wave evidence from other candidates.
func (p *Pool) publishUDPAdmission(ctx context.Context, probe *health.UDPProbe, epoch uint64, result udpResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.udpEpoch != epoch || ctx.Err() != nil {
		return
	}
	now := time.Now()
	status := udpNextStatus(probe, p.udpStatuses[result.id], result, nil, now)
	if !status.eligible(now) {
		return
	}
	if p.udpStatuses == nil {
		p.udpStatuses = make(map[string]UDPStatus)
	}
	p.udpStatuses[result.id] = status
	m := status.member()
	p.udpMembers = slices.DeleteFunc(p.udpMembers, func(previous Member) bool { return previous.ID == m.ID })
	i := sort.Search(len(p.udpMembers), func(i int) bool { return !faster(p.udpMembers[i], m) })
	p.udpMembers = slices.Insert(p.udpMembers, i, m)
}

func probeCandidateUDP(parent context.Context, c Config, candidate candidateroute.Candidate) udpResult {
	ctx, cancel := context.WithTimeout(parent, c.SurveyTimeout)
	defer cancel()
	result := udpResult{id: candidate.ID()}
	_ = candidate.WithOutbound(func(out adapter.Outbound) {
		result.unsupported = !slices.Contains(out.Network(), "udp")
		if !result.unsupported {
			result.decision, _ = new(health.Monitor).EvaluateUDP(ctx, candidate.Route(), c.Profile)
		}
	})
	return result
}

func (p *Pool) applyUDPResults(probe *health.UDPProbe, results []udpResult, now time.Time) {
	method := probe.QualificationMethod()
	reachable := make(map[string]bool)
	corroborated := make(map[string]bool)
	for _, result := range results {
		for _, m := range result.decision.UDPResults {
			if m.OK {
				reachable[m.Provider] = true
				if result.decision.UDPAvailable && m.Method == method {
					corroborated[m.Provider] = true
				}
			}
		}
	}
	p.udpProviders = make([]UDPProviderStatus, 0, len(probe.Providers))
	for _, provider := range probe.Providers {
		state := "unconfirmed"
		if reachable[provider.ID] {
			state = "reachable"
		}
		p.udpProviders = append(p.udpProviders, UDPProviderStatus{ID: provider.ID, Method: provider.Method, State: state})
	}
	if p.udpStatuses == nil {
		p.udpStatuses = make(map[string]UDPStatus, len(results))
	}
	p.udpMembers = p.udpMembers[:0]
	for _, result := range results {
		status := udpNextStatus(probe, p.udpStatuses[result.id], result, corroborated, now)
		p.udpStatuses[result.id] = status
		if status.eligible(now) {
			p.udpMembers = append(p.udpMembers, status.member())
		}
	}
	sort.Slice(p.udpMembers, func(i, j int) bool { return faster(p.udpMembers[i], p.udpMembers[j]) })
}

func udpNextStatus(probe *health.UDPProbe, previous UDPStatus, result udpResult, corroborated map[string]bool, now time.Time) UDPStatus {
	method := probe.QualificationMethod()
	status := UDPStatus{ID: result.id, Method: method, State: "excluded", Reason: "threshold", LastSuccess: previous.LastSuccess, Failures: previous.Failures + 1}
	if result.unsupported {
		status.Reason = "unsupported"
		return status
	}
	var latency time.Duration
	var latest time.Time
	candidateFailed := false
	for _, sample := range result.decision.UDPResults {
		if sample.Method != method {
			continue
		}
		status.Attempts++
		if sample.OK {
			status.Successes++
			latency += sample.Duration
			if end := sample.At.Add(sample.Duration); end.After(latest) {
				latest = end
			}
		} else if corroborated[sample.Provider] {
			candidateFailed = true
		}
	}
	if result.decision.UDPAvailable && status.Successes > 0 {
		status.State, status.Reason, status.Failures = "qualified", "", 0
		status.LastSuccess, status.Latency = latest, latency/time.Duration(status.Successes)
		if isAutoUDP(probe) {
			status.Expires = latest.Add(3 * probe.EffectiveInterval())
		}
		return status
	}
	if !isAutoUDP(probe) {
		return status
	}
	if candidateFailed {
		status.Reason = "candidate_failed"
		return status
	}
	status.Reason = "inconclusive"
	if previous.State == "qualified" || previous.State == "degraded" {
		status.State, status.Expires = "degraded", previous.Expires
		status.Latency, status.Successes, status.Attempts = previous.Latency, previous.Successes, previous.Attempts
		return status.at(now)
	}
	if previous.Reason == "expired" {
		status.Reason = "expired"
	}
	return status
}
