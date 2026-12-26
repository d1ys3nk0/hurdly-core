package pool

import (
	"context"
	"errors"

	"github.com/d1ys3nk0/hurdly/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly/app/internal/health"
)

// VerifyActive freshly probes the active candidate using its admitted profile.
// A concurrent survey or membership change invalidates the result. The caller
// remains responsible for keeping the batch alive while using the candidate.
func (p *Pool) VerifyActive(ctx context.Context, c candidateroute.Candidate) error {
	p.mu.RLock()
	active := false
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			active = true
			break
		}
	}
	if p.running || !active || !c.Open() || p.routes[c.ID()] != c.Route() {
		p.mu.RUnlock()
		return errors.New("candidate is not an active member")
	}
	generation := p.snapshot.Generation
	profile := p.profile
	profile.Targets = append([]health.Target(nil), profile.Targets...)
	p.mu.RUnlock()
	decision, err := c.Evaluate(ctx, profile, new(health.Monitor))
	if err != nil {
		return err
	}
	if !decision.Eligible {
		return errors.New("candidate failed fresh qualification")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.running || p.snapshot.Generation != generation || !c.Open() || p.routes[c.ID()] != c.Route() {
		return errors.New("pool changed during qualification")
	}
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			return nil
		}
	}
	return errors.New("candidate is no longer active")
}
