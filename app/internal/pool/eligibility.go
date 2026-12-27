package pool

import "github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"

// Eligible reports active membership for this particular open candidate generation.
// Callers must also manage the batch lifetime while using the candidate.
func (p *Pool) Eligible(c candidateroute.Candidate) bool {
	return p.EligibleTransport(c, false)
}

// EligibleTransport requires a fresh UDP qualification for datagrams.
func (p *Pool) EligibleTransport(c candidateroute.Candidate, udp bool) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !c.Open() || p.routes[c.ID()] != c.Route() {
		return false
	}
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			return !udp || m.UDPAvailable
		}
	}
	return false
}
