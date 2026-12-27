package pool

import (
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
)

// Eligible reports active membership for this particular open candidate generation.
// Callers must also manage the batch lifetime while using the candidate.
func (p *Pool) Eligible(c candidateroute.Candidate) bool {
	return p.EligibleTransport(c, false)
}

// ActiveMembers returns the current rotation for one transport.
func (p *Pool) ActiveMembers(udp bool) []Member {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if udp {
		return p.udpActiveLocked(time.Now())
	}
	return append([]Member(nil), p.snapshot.Active...)
}

// EligibleTransport requires a fresh UDP qualification for datagrams.
func (p *Pool) EligibleTransport(c candidateroute.Candidate, udp bool) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !c.Open() || p.routes[c.ID()] != c.Route() {
		return false
	}
	if udp {
		for _, m := range p.udpActiveLocked(time.Now()) {
			if m.ID == c.ID() {
				return true
			}
		}
		return false
	}
	for _, m := range p.snapshot.Active {
		if m.ID == c.ID() {
			return true
		}
	}
	return false
}
