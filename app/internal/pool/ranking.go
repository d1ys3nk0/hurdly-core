package pool

import (
	"sort"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

// SetRankingIncumbent records the latest choice of the fastest selector.
func (p *Pool) SetRankingIncumbent(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rankingEnabled = true
	p.rankingIncumbent = id
}

// RestoreRankingIncumbent applies an inherited selection to a freshly qualified pool.
func (p *Pool) RestoreRankingIncumbent(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rankingIncumbent = id
	p.protectRankingIncumbent(&p.snapshot, true)
}

// ChallengerWins compares transfer durations without rounding the strict boundary.
func ChallengerWins(challenger, incumbent time.Duration, percent int) bool {
	if percent == 0 {
		return challenger < incumbent-incumbent/10
	}
	threshold := incumbent/100*time.Duration(percent) + incumbent%100*time.Duration(percent)/100
	remainder := incumbent % 100 * time.Duration(percent) % 100
	return challenger < threshold || (challenger == threshold && remainder > 0)
}

func (p *Pool) protectRankingIncumbent(snapshot *Snapshot, complete bool) {
	if !p.rankingEnabled || !p.profile.DynamicRanking || p.rankingIncumbent == "" || len(snapshot.Active) == 0 {
		return
	}
	for i, incumbent := range snapshot.Reserve {
		if incumbent.ID != p.rankingIncumbent || incumbent.Median <= 0 {
			continue
		}
		if !complete || !ChallengerWins(snapshot.Active[0].Median, incumbent.Median, p.profile.DynamicRankingSwitchThresholdPercent) {
			last := len(snapshot.Active) - 1
			snapshot.Active[last], snapshot.Reserve[i] = incumbent, snapshot.Active[last]
			sort.Slice(snapshot.Reserve, func(i, j int) bool { return faster(snapshot.Reserve[i], snapshot.Reserve[j]) })
		}
		return
	}
}

func faster(a, b Member) bool {
	if a.Median != b.Median {
		return a.Median < b.Median
	}
	return a.ID < b.ID
}

// RankQualified considers reserves verified in the same completed recovery round.
// Existing active members continue to be removed on health grounds by ReplaceLost.
func (p *Pool) RankQualified(generation uint64, decisions map[string]health.Decision) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.rankingEnabled || !p.profile.DynamicRanking || p.running || p.snapshot.Generation != generation || len(p.snapshot.Active) == 0 {
		return
	}
	ranked := append([]Member(nil), p.snapshot.Active...)
	var remaining []Member
	for _, reserve := range p.snapshot.Reserve {
		if decisions[reserve.ID].Eligible {
			ranked = append(ranked, reserve)
		} else {
			remaining = append(remaining, reserve)
		}
	}
	sort.Slice(ranked, func(i, j int) bool { return faster(ranked[i], ranked[j]) })
	end := min(len(ranked), p.activeLimit)
	next := p.snapshot
	next.Active, next.Reserve = ranked[:end], append(ranked[end:], remaining...)
	p.protectRankingIncumbent(&next, decisions[p.rankingIncumbent].Eligible)
	for i, member := range next.Active {
		if i >= len(p.snapshot.Active) || member.ID != p.snapshot.Active[i].ID {
			next.Generation++
			p.snapshot = next
			return
		}
	}
}
