package pool

import (
	"context"
	"errors"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/sagernet/sing-box/adapter"
)

// ActiveProof binds a fresh verification to a pool generation and candidate.
type ActiveProof struct {
	pool       *Pool
	candidate  candidateroute.Candidate
	generation uint64
}

// PrepareActive freshly probes the active candidate using its admitted profile.
func (p *Pool) PrepareActive(ctx context.Context, c candidateroute.Candidate) (*ActiveProof, error) {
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
		return nil, errors.New("candidate is not an active member")
	}
	generation := p.snapshot.Generation
	profile := p.profile
	profile.Targets = append([]health.Target(nil), profile.Targets...)
	profile.UDP = nil
	p.mu.RUnlock()
	decision, err := c.Evaluate(ctx, profile, new(health.Monitor))
	if err != nil {
		return nil, err
	}
	if !decision.Eligible {
		return nil, errors.New("candidate failed fresh qualification")
	}
	return &ActiveProof{pool: p, candidate: c, generation: generation}, nil
}

// Commit revalidates the proof and executes fn while pool membership and batch lifetime are guarded.
// The caller must acquire its own locks before calling Commit.
func (proof *ActiveProof) Commit(fn func()) error {
	if proof == nil || proof.pool == nil || fn == nil {
		return errors.New("invalid proof")
	}
	p, c := proof.pool, proof.candidate
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.running || p.snapshot.Generation != proof.generation || p.routes[c.ID()] != c.Route() {
		return errors.New("pool changed during qualification")
	}
	active := false
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			active = true
			break
		}
	}
	if !active {
		return errors.New("candidate is no longer active")
	}
	return c.WithOutbound(func(adapter.Outbound) { fn() })
}

// VerifyActive freshly verifies and revalidates an active candidate.
func (p *Pool) VerifyActive(ctx context.Context, c candidateroute.Candidate) error {
	proof, err := p.PrepareActive(ctx, c)
	if err != nil {
		return err
	}
	return proof.Commit(func() {})
}
