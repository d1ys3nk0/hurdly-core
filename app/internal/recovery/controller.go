// Package recovery rechecks pool members without using monitoring routes for client traffic.
package recovery

import (
	"context"
	"errors"

	"github.com/d1ys3nk0/hurdly/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly/app/internal/health"
	"github.com/d1ys3nk0/hurdly/app/internal/pool"
)

// Reference is an explicitly enabled, independent monitoring route. It is not
// returned as a member and must never be used for client traffic.
type Reference struct {
	Enabled bool
	Route   *health.Route
}
type Result struct {
	Lost        []string
	Assessments map[string]health.Assessment
	Reference   *health.Decision
	Complete    bool
	AllFailed   bool
}

// Recheck measures the bound candidates afresh. Only failures corroborated by
// same-target peer measurements are removed. A reference is observed when
// enabled but cannot trigger full-pool removal on a single round.
func Recheck(ctx context.Context, p *pool.Pool, cfg pool.Config, bound []candidateroute.Candidate, ref Reference) (Result, error) {
	return recheck(ctx, p, cfg, bound, ref, nil)
}

func recheck(ctx context.Context, p *pool.Pool, cfg pool.Config, bound []candidateroute.Candidate, ref Reference, skip map[string]bool) (Result, error) {
	result := Result{Assessments: make(map[string]health.Assessment)}
	if p == nil || cfg.SurveyTimeout <= 0 || health.ValidateProfile(cfg.Profile) != nil || (ref.Enabled && ref.Route == nil) {
		return result, errors.New("invalid recovery configuration")
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.SurveyTimeout)
	defer cancel()
	snap := p.Snapshot()
	monitor := new(health.Monitor)
	decisions := make(map[string]health.Decision, len(bound))
	valid := make(map[string]bool, len(bound))
	attempted := 0
	for _, c := range bound {
		if skip[c.ID()] {
			continue
		}
		attempted++
		d, err := c.Evaluate(ctx, cfg.Profile, monitor)
		if err == nil {
			decisions[c.ID()] = d
			valid[c.ID()] = true
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
	}
	result.Complete = attempted > 0 && len(decisions) == attempted
	allFailed := result.Complete
	for _, d := range decisions {
		if d.Eligible {
			allFailed = false
			break
		}
	}
	result.AllFailed = allFailed
	if ref.Enabled && allFailed {
		d, err := new(health.Monitor).Evaluate(ctx, ref.Route, cfg.Profile, 0)
		if err == nil {
			result.Reference = &d
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
	}
	for _, m := range snap.Active {
		d, ok := decisions[m.ID]
		if !ok || !valid[m.ID] {
			result.Assessments[m.ID] = health.Inconclusive
			continue
		}
		if d.Eligible {
			result.Assessments[m.ID] = health.Healthy
			continue
		}
		if corroborated(d, decisions, m.ID, cfg.Profile) {
			result.Assessments[m.ID] = health.CandidatePathFailed
			result.Lost = append(result.Lost, m.ID)
		} else {
			result.Assessments[m.ID] = health.Inconclusive
		}
	}
	if len(result.Lost) > 0 {
		if err := p.ReplaceLost(ctx, cfg, bound, snap.Generation, result.Lost); err != nil {
			return result, err
		}
	}
	return result, nil
}

func corroborated(d health.Decision, all map[string]health.Decision, id string, profile health.Profile) bool {
	failed := false
	for i, target := range profile.Targets {
		if !target.Required {
			continue
		}
		if i >= len(d.Results) || len(d.Results[i]) != profile.Rounds {
			return false
		}
		successes := 0
		for _, v := range d.Results[i] {
			if v.OK {
				successes++
			}
		}
		if successes >= profile.Successes {
			continue
		}
		failed = true
		comparable := successes
		for round, v := range d.Results[i] {
			if v.OK {
				continue
			}
			for other, peer := range all {
				if other != id && i < len(peer.Results) && round < len(peer.Results[i]) && health.Compare(v, peer.Results[i][round]) == health.CandidatePathFailed {
					comparable++
					break
				}
			}
		}
		if comparable < profile.Successes {
			return false
		}
	}
	return failed
}
