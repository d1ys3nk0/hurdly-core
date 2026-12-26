package selection

import (
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/candidateroute"
)

// Flow contains identities supplied by the inbound after authentication.
type Flow struct {
	Source                netip.Addr
	Username, Destination string
	Port                  uint16
	UDP                   bool
}
type assignment struct {
	id      string
	expires time.Time
}
type stickyState struct {
	key     string
	strict  bool
	ttl     time.Duration
	limit   int
	entries map[string]assignment
}

// ConfigureSticky sets per-pool idle expiry and bounded assignment capacity.
// Zero values select a one-hour expiry and 4096 entries.
func (s *Selector) ConfigureSticky(key string, strict bool, ttl time.Duration, limit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == "" {
		key = "source-ip"
	}
	if ttl <= 0 {
		ttl = time.Hour
	}
	if limit <= 0 {
		limit = 4096
	}
	s.sticky = stickyState{key: key, strict: strict, ttl: ttl, limit: limit, entries: make(map[string]assignment)}
}
func (s *Selector) selectSticky(f Flow) (candidateroute.Candidate, error) {
	st := &s.sticky
	if st.entries == nil {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	source := ""
	if f.Source.IsValid() {
		source = f.Source.Unmap().String()
	}
	destination := strings.TrimSuffix(strings.ToLower(f.Destination), ".")
	if ip, err := netip.ParseAddr(destination); err == nil {
		destination = ip.Unmap().String()
	}
	if destination != "" && f.Port != 0 {
		destination += ":" + strconv.Itoa(int(f.Port))
	} else {
		destination = ""
	}
	var key string
	switch st.key {
	case "source-ip":
		key = source
	case "username":
		key = f.Username
	case "destination":
		key = destination
	case "source-ip-destination":
		if source != "" && destination != "" {
			key = source + "|" + destination
		}
	}
	if key == "" {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	if f.UDP {
		key = "udp|" + key
	} else {
		key = "tcp|" + key
	}
	now := time.Now()
	for k, a := range st.entries {
		if !now.Before(a.expires) {
			delete(st.entries, k)
		}
	}
	a, exists := st.entries[key]
	snapshot := s.pool.Snapshot()
	eligible := make([]string, 0, len(snapshot.Active))
	for _, m := range snapshot.Active {
		if c, ok := s.candidates[m.ID]; ok && (!f.UDP || m.UDPAvailable) && s.pool.Eligible(c) {
			eligible = append(eligible, m.ID)
		}
	}
	sort.Strings(eligible)
	if exists {
		for _, id := range eligible {
			if id == a.id {
				a.expires = now.Add(st.ttl)
				st.entries[key] = a
				if !s.pool.EligibleTransport(s.candidates[id], f.UDP) {
					return candidateroute.Candidate{}, ErrUnavailable
				}
				return s.candidates[id], nil
			}
		}
		if st.strict {
			return candidateroute.Candidate{}, ErrUnavailable
		}
	}
	if len(eligible) == 0 || (!exists && len(st.entries) >= st.limit) {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	id := eligible[s.next%uint64(len(eligible))]
	s.next++
	st.entries[key] = assignment{id: id, expires: now.Add(st.ttl)}
	if !s.pool.EligibleTransport(s.candidates[id], f.UDP) {
		return candidateroute.Candidate{}, ErrUnavailable
	}
	return s.candidates[id], nil
}
