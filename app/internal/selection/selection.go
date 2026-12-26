// Package selection chooses a qualified pool member for each new flow.
package selection

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/d1ys3nk0/hurdly/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly/app/internal/pool"
)

var ErrUnavailable = errors.New("qualified pool member unavailable")

type Selector struct {
	mu            sync.Mutex
	pinMu         sync.Mutex
	mode, current string
	next          uint64
	pool          *pool.Pool
	candidates    map[string]candidateroute.Candidate
	loads         map[string]uint64
}

// New binds selection to the same candidate routes and pool used for qualification.
func New(mode string, p *pool.Pool, candidates []candidateroute.Candidate) (*Selector, error) {
	if p == nil {
		return nil, errors.New("invalid selection configuration")
	}
	switch mode {
	case "failover", "fastest", "round-robin", "manual", "least-connections":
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
	return s, nil
}

// Select returns a candidate already admitted by the latest pool snapshot.
func (s *Selector) Select() (candidateroute.Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.selectLocked()
}

func (s *Selector) selectLocked() (candidateroute.Candidate, error) {
	snapshot := s.pool.Snapshot()
	active := snapshot.Active[:0]
	for _, member := range snapshot.Active {
		if candidate, ok := s.candidates[member.ID]; ok && s.pool.Eligible(candidate) {
			active = append(active, member)
		}
	}
	snapshot.Active = active
	id, err := s.selectID(snapshot)
	if err != nil {
		return candidateroute.Candidate{}, err
	}
	c, ok := s.candidates[id]
	if !ok || !s.pool.Eligible(c) {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	return c, nil
}

// Acquire binds one flow to an eligible candidate until release. Release is idempotent.
func (s *Selector) Acquire() (candidateroute.Candidate, func(), error) {
	s.mu.Lock()
	c, err := s.selectLocked()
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
