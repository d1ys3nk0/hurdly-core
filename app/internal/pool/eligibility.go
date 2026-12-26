package pool

import "github.com/d1ys3nk0/hurdly/app/internal/candidateroute"

// Eligible reports active membership for this particular open candidate generation.
// Callers must also manage the batch lifetime while using the candidate.
func (p *Pool) Eligible(c candidateroute.Candidate) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !c.Open() || p.routes[c.ID()] != c.Route() {
		return false
	}
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			return true
		}
	}
	return false
}
