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

// ReplaceLost removes confirmed lost active members and freshly checks reserves
// before promotion. The caller must classify losses independently. Generation
// binds that assessment to the snapshot from which it was made. A nil return
// confirms removal; reserve promotion is best effort and visible in Snapshot.
func (p *Pool) ReplaceLost(ctx context.Context, c Config, bound []candidateroute.Candidate, generation uint64, lost []string) error {
	if c.Profile.UDP != nil {
		udp := *c.Profile.UDP
		c.Profile.UDP = &udp
	}
	c.Profile.Targets = append([]health.Target(nil), c.Profile.Targets...)
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	if p.running || generation == 0 || p.snapshot.Generation != generation || !reflect.DeepEqual(p.profile, c.Profile) || p.minimum != c.Minimum || p.activeLimit != c.ActiveLimit || c.SurveyTimeout <= 0 || len(bound) != len(p.routes) {
		p.mu.Unlock()
		return errors.New("stale or incompatible pool transition")
	}
	lookup := make(map[string]candidateroute.Candidate, len(bound))
	for i, b := range bound {
		if !b.Open() || (i > 0 && !b.SameBatch(bound[0])) || p.routes[b.ID()] != b.Route() || lookup[b.ID()].ID() != "" {
			p.mu.Unlock()
			return errors.New("invalid candidate generation")
		}
		lookup[b.ID()] = b
	}
	removed := make(map[string]bool, len(lost))
	for _, id := range lost {
		found := false
		for _, m := range p.snapshot.Active {
			if m.ID == id {
				found = true
				break
			}
		}
		if !found || removed[id] {
			p.mu.Unlock()
			return errors.New("lost member is not active")
		}
		removed[id] = true
	}
	if len(removed) == 0 {
		p.mu.Unlock()
		return errors.New("no lost members")
	}
	previous := p.snapshot
	active := make([]Member, 0, len(previous.Active))
	for _, m := range previous.Active {
		if !removed[m.ID] {
			active = append(active, m)
		}
	}
	state := Degraded
	if len(active) >= c.Minimum {
		state = Ready
	}
	p.snapshot = Snapshot{Generation: generation + 1, State: state, Active: append([]Member(nil), active...), Reserve: append([]Member(nil), previous.Reserve...), Complete: previous.Complete}
	p.running = true
	epoch := p.udpEpoch
	p.mu.Unlock()
	parent := ctx
	var promoted []candidateroute.Candidate
	defer func() {
		p.mu.Lock()
		p.running = false
		p.mu.Unlock()
		if c.Profile.UDP != nil {
			for _, candidate := range promoted {
				p.launchUDP(parent, c, candidate, epoch)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, c.SurveyTimeout)
	defer cancel()
	reserve := make([]Member, 0, len(previous.Reserve))
	monitor := new(health.Monitor)
	for _, m := range previous.Reserve {
		if len(active) >= c.ActiveLimit {
			reserve = append(reserve, m)
			continue
		}
		profile := c.Profile
		profile.UDP = nil
		d, err := lookup[m.ID].Evaluate(ctx, profile, monitor)
		if err != nil {
			return nil // confirmed removal is already published
		}
		if d.Eligible {
			durations := []time.Duration{}
			for _, target := range d.Results {
				for _, v := range target {
					if v.OK {
						durations = append(durations, v.Duration)
					}
				}
			}
			if len(durations) > 0 {
				sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
				n := len(durations)
				median := durations[n/2]
				if n%2 == 0 {
					median = durations[n/2-1] + (median-durations[n/2-1])/2
				}
				successes, attempts := probeCounts(d)
				active = append(active, Member{ID: m.ID, UDPAvailable: false, Median: median, ProbeSuccesses: successes, ProbeAttempts: attempts})
				promoted = append(promoted, lookup[m.ID])
				continue
			}
		}
		reserve = append(reserve, m)
	}
	if ctx.Err() != nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range bound {
		if !b.Open() {
			return nil
		}
	}
	if p.snapshot.Generation != generation+1 {
		return nil
	}
	state = Degraded
	if len(active) >= c.Minimum {
		state = Ready
	}
	p.snapshot = Snapshot{Generation: generation + 2, State: state, Active: active, Reserve: reserve, Complete: previous.Complete}
	return nil
}
