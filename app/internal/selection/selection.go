// Package selection chooses a qualified pool member for each new flow.
package selection

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
)

var ErrUnavailable = errors.New("qualified pool member unavailable")

// ErrRestricted means selection requirements prevent routing even if a pool member exists.
var ErrRestricted = errors.New("selection requirements not satisfied")

type Selector struct {
	mu            sync.Mutex
	pinMu         sync.Mutex
	mode, current string
	next          uint64
	switches      uint64
	pool          *pool.Pool
	candidates    map[string]candidateroute.Candidate
	loads         map[string]uint64
	credits       map[string]int64
	sticky        stickyState
	udp           *Selector
	udpTransport  bool
}

// New binds selection to the same candidate routes and pool used for qualification.
func New(mode string, p *pool.Pool, candidates []candidateroute.Candidate) (*Selector, error) {
	if p == nil {
		return nil, errors.New("invalid selection configuration")
	}
	switch mode {
	case "failover", "fastest", "round-robin", "manual", "least-connections", "weighted", "sticky":
	default:
		return nil, errors.New("invalid selection mode")
	}
	s := &Selector{mode: mode, pool: p, candidates: make(map[string]candidateroute.Candidate), loads: make(map[string]uint64)}
	for i, c := range candidates {
		if !c.Open() || (i > 0 && !c.SameBatch(candidates[0])) || s.candidates[c.ID()].ID() != "" {
			return nil, errors.New("invalid candidate batch")
		}
		s.candidates[c.ID()] = c
	}
	s.udp = &Selector{mode: mode, udpTransport: true, pool: p, candidates: s.candidates, loads: make(map[string]uint64)}
	if mode == "fastest" {
		p.SetRankingIncumbent("")
	}
	return s, nil
}

// RankingStats reports the dynamic fastest selection without exposing its identity.
// A selection is available only after a flow has chosen a currently active member.
func (s *Selector) RankingStats() (time.Duration, uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mode != "fastest" || !s.pool.DynamicRanking() || s.current == "" {
		return 0, s.switches, false
	}
	for _, member := range s.pool.Snapshot().Active {
		if member.ID == s.current && member.Median > 0 {
			return member.Median, s.switches, true
		}
	}
	return 0, s.switches, false
}

// Select returns a candidate already admitted by the latest pool snapshot.
func (s *Selector) Select() (candidateroute.Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.selectLocked(false)
}

func (s *Selector) selectLocked(udp bool) (candidateroute.Candidate, error) {
	snapshot := pool.Snapshot{Active: s.pool.ActiveMembers(udp)}
	active := snapshot.Active[:0]
	for _, member := range snapshot.Active {
		if candidate, ok := s.candidates[member.ID]; ok && s.pool.EligibleTransport(candidate, udp) {
			active = append(active, member)
		}
	}
	snapshot.Active = active
	id, err := s.selectID(snapshot)
	if err != nil {
		return candidateroute.Candidate{}, err
	}
	c, ok := s.candidates[id]
	if !ok || !s.pool.EligibleTransport(c, udp) {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	return c, nil
}

// Acquire binds one flow to an eligible candidate until release. Release is idempotent.
func (s *Selector) Acquire() (candidateroute.Candidate, func(), error) {
	return s.AcquireFlow(Flow{})
}

func (s *Selector) AcquireFlow(flow Flow) (candidateroute.Candidate, func(), error) {
	if flow.UDP && s.udp != nil && s.mode != "sticky" {
		return s.udp.AcquireFlow(flow)
	}
	s.mu.Lock()
	var c candidateroute.Candidate
	var err error
	if s.mode == "sticky" {
		c, err = s.selectSticky(flow)
	} else {
		c, err = s.selectLocked(flow.UDP)
	}
	if err != nil {
		s.mu.Unlock()
		return candidateroute.Candidate{}, nil, err
	}
	s.loads[c.ID()]++
	s.mu.Unlock()
	var once sync.Once
	return c, func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.loads[c.ID()]--
			if s.loads[c.ID()] == 0 {
				delete(s.loads, c.ID())
			}
		})
	}, nil
}

func (s *Selector) selectID(snapshot pool.Snapshot) (string, error) {
	ids := make([]string, 0, len(snapshot.Active))
	for _, m := range snapshot.Active {
		ids = append(ids, m.ID)
	}
	if len(ids) == 0 {
		return "", ErrUnavailable
	}
	contains := func(id string) bool {
		for _, v := range ids {
			if v == id {
				return true
			}
		}
		return false
	}
	switch s.mode {
	case "weighted":
		return s.weighted(snapshot.Active)
	case "least-connections":
		sort.Strings(ids)
		best := ids[0]
		for _, id := range ids[1:] {
			if s.loads[id] < s.loads[best] {
				best = id
			}
		}
		return best, nil
	case "manual":
		if !contains(s.current) {
			return "", ErrUnavailable
		}
		return s.current, nil
	case "failover":
		if contains(s.current) {
			return s.current, nil
		}
		s.current = ids[0]
		return s.current, nil
	case "fastest":
		best := snapshot.Active[0]
		for _, m := range snapshot.Active[1:] {
			if m.Median < best.Median || (m.Median == best.Median && m.ID < best.ID) {
				best = m
			}
		}
		if !s.udpTransport && s.pool.DynamicRanking() {
			for _, current := range snapshot.Active {
				if current.ID == s.current && current.Median > 0 {
					if !pool.ChallengerWins(best.Median, current.Median, s.pool.DynamicRankingSwitchThresholdPercent()) {
						return current.ID, nil
					}
				}
			}
			if s.current != "" && s.current != best.ID {
				s.switches++
			}
			s.current = best.ID
			s.pool.SetRankingIncumbent(best.ID)
		}
		return best.ID, nil
	case "round-robin":
		sort.Strings(ids)
		id := ids[s.next%uint64(len(ids))]
		s.next++
		return id, nil
	}
	return "", ErrUnavailable
}

// Pin requires a fresh successful probe and retains the old pin on any failure.
func (s *Selector) Pin(ctx context.Context, id string) error {
	s.pinMu.Lock()
	defer s.pinMu.Unlock()
	if s.mode != "manual" {
		return errors.New("selection is not manual")
	}
	c, ok := s.candidates[id]
	if !ok || !c.Open() {
		return ErrUnavailable
	}
	proof, err := s.pool.PrepareActive(ctx, c)
	if err != nil {
		return ErrUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := proof.Commit(func() { s.current = id }); err != nil {
		return ErrUnavailable
	}
	s.udp.mu.Lock()
	s.udp.current = id
	s.udp.mu.Unlock()
	return nil
}

// ManualPin returns the accepted manual pin, whether or not it remains eligible.
func (s *Selector) ManualPin() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mode != "manual" {
		return ""
	}
	return s.current
}

// weighted uses smooth weighted round robin. Unknown measurements are ineligible.
func (s *Selector) weighted(members []pool.Member) (string, error) {
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	var fastest time.Duration
	for _, m := range members {
		if m.Median > 0 && m.ProbeAttempts > 0 && m.ProbeSuccesses > 0 && m.ProbeSuccesses <= m.ProbeAttempts && (fastest == 0 || m.Median < fastest) {
			fastest = m.Median
		}
	}
	if fastest == 0 {
		return "", ErrUnavailable
	}
	weights := make(map[string]int64, len(members))
	var total int64
	for _, m := range members {
		if m.Median <= 0 || m.ProbeAttempts <= 0 || m.ProbeSuccesses <= 0 || m.ProbeSuccesses > m.ProbeAttempts {
			continue
		}
		latency := int64(100 * float64(fastest) / float64(m.Median))
		if latency < 10 {
			latency = 10
		}
		reliability := int64(100 * m.ProbeSuccesses / m.ProbeAttempts)
		if reliability < 1 {
			reliability = 1
		}
		weight := latency * reliability
		load := s.loads[m.ID]
		if load >= uint64(weight) {
			weight = 1
		} else {
			weight /= int64(load + 1)
			if weight < 1 {
				weight = 1
			}
		}
		weights[m.ID] = weight
		total += weight
	}
	if s.credits == nil {
		s.credits = make(map[string]int64)
	}
	for id := range s.credits {
		if _, ok := weights[id]; !ok {
			delete(s.credits, id)
		}
	}
	best := ""
	var bestCredit int64
	for _, m := range members {
		w, ok := weights[m.ID]
		if !ok {
			continue
		}
		credit := s.credits[m.ID]
		if credit > total {
			credit = total
		}
		if credit < -total {
			credit = -total
		}
		credit += w
		s.credits[m.ID] = credit
		if best == "" || credit > bestCredit {
			best = m.ID
			bestCredit = credit
		}
	}
	s.credits[best] -= total
	return best, nil
}

// InheritState preserves manual pins and sticky assignments across a candidate
// generation replacement. The caller must fence new selections on old until
// publication. Existing flow loads belong to the old generation.
func (s *Selector) InheritState(old *Selector) error {
	if old == nil || old == s {
		return errors.New("invalid prior selector")
	}
	old.mu.Lock()
	mode, current, switches := old.mode, old.current, old.switches
	sticky := old.sticky
	if sticky.entries != nil {
		sticky.entries = make(map[string]assignment, len(old.sticky.entries))
		for key, value := range old.sticky.entries {
			sticky.entries[key] = value
		}
	}
	old.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if mode != s.mode {
		return errors.New("incompatible selection mode")
	}
	if mode == "sticky" {
		if sticky.key != s.sticky.key || sticky.strict != s.sticky.strict || sticky.ttl != s.sticky.ttl || sticky.limit != s.sticky.limit {
			return errors.New("incompatible sticky configuration")
		}
		s.sticky.entries = sticky.entries
	}
	if mode == "manual" || mode == "fastest" {
		s.current = current
		s.switches = switches
	}
	if mode == "fastest" && s.udp != nil {
		s.pool.RestoreRankingIncumbent(current)
	}
	if s.udp != nil && old.udp != nil {
		return s.udp.InheritState(old.udp)
	}
	return nil
}
