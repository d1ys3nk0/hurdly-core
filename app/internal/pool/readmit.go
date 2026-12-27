package pool

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

// Readmit probes a known candidate afresh before adding it back to this pool.
func (p *Pool) Readmit(ctx context.Context, c Config, candidate candidateroute.Candidate, generation uint64) error {
	if c.Profile.UDP != nil {
		udp := *c.Profile.UDP
		c.Profile.UDP = &udp
	}
	c.Profile.Targets = append([]health.Target(nil), c.Profile.Targets...)
	p.mu.Lock()
	if p.running || generation == 0 || p.snapshot.Generation != generation || !reflect.DeepEqual(p.profile, c.Profile) || p.minimum != c.Minimum || p.activeLimit != c.ActiveLimit || c.SurveyTimeout <= 0 || !candidate.Open() || p.routes[candidate.ID()] != candidate.Route() {
		p.mu.Unlock()
		return errors.New("stale or incompatible readmission")
	}
	for _, m := range p.snapshot.Active {
		if m.ID == candidate.ID() {
			p.mu.Unlock()
			return errors.New("candidate already active")
		}
	}
	reserveIndex := -1
	for i, m := range p.snapshot.Reserve {
		if m.ID == candidate.ID() {
			reserveIndex = i
			break
		}
	}
	if reserveIndex >= 0 && len(p.snapshot.Active) >= c.ActiveLimit {
		p.mu.Unlock()
		return errors.New("pool already full")
	}
	p.running = true
	epoch := p.udpEpoch
	p.mu.Unlock()
	parent := ctx
	admitted := false
	defer func() {
		p.mu.Lock()
		p.running = false
		p.mu.Unlock()
		if admitted && c.Profile.UDP != nil {
			p.launchUDP(parent, c, candidate, epoch)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, c.SurveyTimeout)
	defer cancel()
	profile := c.Profile
	profile.UDP = nil
	d, err := candidate.Evaluate(ctx, profile, new(health.Monitor))
	if err != nil {
		return err
	}
	if !d.Eligible {
		return errors.New("candidate failed fresh qualification")
	}
	var durations []time.Duration
	for _, target := range d.Results {
		for _, v := range target {
			if v.OK {
				durations = append(durations, v.Duration)
			}
		}
	}
	if len(durations) == 0 {
		return errors.New("missing qualification measurements")
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	n := len(durations)
	median := durations[n/2]
	if n%2 == 0 {
		median = durations[n/2-1] + (median-durations[n/2-1])/2
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.snapshot.Generation != generation || !candidate.Open() {
		return errors.New("pool changed during qualification")
	}
	if reserveIndex >= 0 {
		p.snapshot.Reserve = append(p.snapshot.Reserve[:reserveIndex], p.snapshot.Reserve[reserveIndex+1:]...)
	}
	successes, attempts := probeCounts(d)
	m := Member{ID: candidate.ID(), UDPAvailable: d.UDPAvailable, Median: median, ProbeSuccesses: successes, ProbeAttempts: attempts}
	if len(p.snapshot.Active) < c.ActiveLimit {
		p.snapshot.Active = append(p.snapshot.Active, m)
	} else {
		p.snapshot.Reserve = append(p.snapshot.Reserve, m)
	}
	if len(p.snapshot.Active) >= c.Minimum {
		p.snapshot.State = Ready
	} else {
		p.snapshot.State = Degraded
	}
	p.snapshot.Generation++
	admitted = true
	return nil
}
