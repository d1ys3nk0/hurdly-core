// Package recovery rechecks pool members without using monitoring routes for client traffic.
package recovery

import (
	"context"
	"errors"
	"sync"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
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
	if p == nil || cfg.SurveyTimeout <= 0 || cfg.Parallel < 1 || cfg.Parallel > 100 || health.ValidateProfile(cfg.Profile) != nil || (ref.Enabled && ref.Route == nil) {
		return result, errors.New("invalid recovery configuration")
	}
	profile := cfg.Profile
	profile.UDP = nil
	candidateCtx, cancel := context.WithTimeout(ctx, cfg.SurveyTimeout)
	defer cancel()
	snap := p.Snapshot()
	monitor := new(health.Monitor)
	decisions := make(map[string]health.Decision, len(bound))
	valid := make(map[string]bool, len(bound))
	type candidateResult struct {
		id       string
		decision health.Decision
		err      error
	}
	jobs := make(chan candidateroute.Candidate)
	results := make(chan candidateResult, len(bound))
	var wg sync.WaitGroup
	for i := 0; i < cfg.Parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				d, err := c.Evaluate(candidateCtx, profile, monitor)
				results <- candidateResult{c.ID(), d, err}
			}
		}()
	}
	attempted := 0
	for _, c := range bound {
		if !skip[c.ID()] {
			attempted++
		}
	}
	go func() {
		defer close(jobs)
		for _, c := range bound {
			if skip[c.ID()] {
				continue
			}
			select {
			case jobs <- c:
			case <-candidateCtx.Done():
				return
			}
		}
	}()
	wg.Wait()
	close(results)
	for r := range results {
		p.RecordProbe(r.decision)
		if r.err == nil {
			if cfg.Profile.DynamicRanking {
				p.RecordCandidateProbe(r.id, r.decision)
			}
			decisions[r.id] = r.decision
			valid[r.id] = true
		}
	}
	candidateErr := candidateCtx.Err()
	result.Complete = candidateErr == nil && attempted > 0 && len(decisions) == attempted
	allFailed := result.Complete && len(snap.Active) > 0
	active := make(map[string]bool, len(snap.Active))
	for _, member := range snap.Active {
		active[member.ID] = true
		if d, ok := decisions[member.ID]; !ok || d.Eligible {
			allFailed = false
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
		if candidateErr == nil && corroborated(d, decisions, m.ID, cfg.Profile) {
			result.Assessments[m.ID] = health.CandidatePathFailed
			result.Lost = append(result.Lost, m.ID)
		} else {
			result.Assessments[m.ID] = health.Inconclusive
		}
	}
	result.AllFailed = allFailed && len(result.Lost) == 0
	var confirmationErr error
	if ref.Enabled && allFailed && len(result.Lost) == 0 {
		confirmCtx, confirmCancel := context.WithTimeout(ctx, cfg.SurveyTimeout)
		type refResult struct {
			d   health.Decision
			err error
		}
		refDone := make(chan refResult, 1)
		if !cfg.Profile.DirectReference {
			go func() {
				d, e := new(health.Monitor).Evaluate(confirmCtx, ref.Route, profile, 0)
				refDone <- refResult{d, e}
			}()
		}
		type candidateConfirmation struct {
			id     string
			d      health.Decision
			err    error
			ref    health.Decision
			refErr error
		}
		jobs := make(chan candidateroute.Candidate)
		results := make(chan candidateConfirmation, len(bound))
		var wg sync.WaitGroup
		monitor := new(health.Monitor)
		for i := 0; i < cfg.Parallel; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for c := range jobs {
					var pair chan refResult
					if cfg.Profile.DirectReference && active[c.ID()] {
						pair = make(chan refResult, 1)
						go func() {
							d, e := new(health.Monitor).Evaluate(confirmCtx, ref.Route, profile, 0)
							pair <- refResult{d, e}
						}()
					}
					d, e := c.Evaluate(confirmCtx, profile, monitor)
					v := candidateConfirmation{id: c.ID(), d: d, err: e}
					if pair != nil {
						rr := <-pair
						v.ref, v.refErr = rr.d, rr.err
					}
					results <- v
				}
			}()
		}
		go func() {
			defer close(jobs)
			for _, c := range bound {
				if skip[c.ID()] {
					continue
				}
				select {
				case jobs <- c:
				case <-confirmCtx.Done():
					return
				}
			}
		}()
		wg.Wait()
		close(results)
		var rr refResult
		if !cfg.Profile.DirectReference {
			rr = <-refDone
		}
		confirmed := make(map[string]health.Decision)
		directConfirmed := 0
		for v := range results {
			if v.err == nil && active[v.id] {
				confirmed[v.id] = v.d
				if cfg.Profile.DirectReference && v.refErr == nil && v.ref.Eligible && !v.d.Eligible {
					directConfirmed++
					rr = refResult{d: v.ref}
				}
			}
		}
		phaseErr := confirmCtx.Err()
		confirmCancel()
		result.AllFailed = false
		if phaseErr != nil {
			confirmationErr = phaseErr
			result.Complete = false
		}
		if cfg.Profile.DirectReference {
			if directConfirmed == len(active) && len(active) > 0 {
				result.Reference = &rr.d
				result.AllFailed = true
			}
		} else if rr.err == nil {
			result.Reference = &rr.d
			result.AllFailed = len(confirmed) == len(active) && confirmedByReference(confirmed, rr.d, cfg.Profile)
		}
	}

	if candidateErr != nil {
		return result, candidateErr
	}
	if confirmationErr != nil {
		return result, confirmationErr
	}
	if len(result.Lost) > 0 {
		if err := p.ReplaceLost(ctx, cfg, bound, snap.Generation, result.Lost); err != nil {
			return result, err
		}
	} else if result.Complete && !result.AllFailed {
		p.RankQualified(snap.Generation, decisions)
	}
	return result, nil
}

func corroborated(d health.Decision, all map[string]health.Decision, id string, profile health.Profile) bool {
	if profile.AnyRequired {
		comparable := 0
		for round := 0; round < profile.Rounds; round++ {
			candidateOK, referenceOK := false, false
			for i, target := range profile.Targets {
				if !target.Required {
					continue
				}
				if i >= len(d.Results) || round >= len(d.Results[i]) {
					return false
				}
				v := d.Results[i][round]
				if v.OK {
					candidateOK = true
					break
				}
				for other, peer := range all {
					if other != id && i < len(peer.Results) && round < len(peer.Results[i]) && overlap(v, peer.Results[i][round]) && peer.Results[i][round].OK {
						referenceOK = true
					}
				}
			}
			if candidateOK || referenceOK {
				comparable++
			}
		}
		return !d.Eligible && comparable >= profile.Successes
	}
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
				if other != id && i < len(peer.Results) && round < len(peer.Results[i]) && overlap(v, peer.Results[i][round]) && health.Compare(v, peer.Results[i][round]) == health.CandidatePathFailed {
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

// overlap requires observed, positive probe windows from the same target and round.
// A later success alone cannot distinguish node loss from provider recovery.
func overlap(a, b health.Measurement) bool {
	if a.At.IsZero() || b.At.IsZero() || a.Duration <= 0 || b.Duration <= 0 {
		return false
	}
	return a.At.Before(b.At.Add(b.Duration)) && b.At.Before(a.At.Add(a.Duration))
}

func confirmedByReference(candidates map[string]health.Decision, reference health.Decision, profile health.Profile) bool {
	if !reference.Eligible || len(candidates) == 0 {
		return false
	}
	peers := map[string]health.Decision{"reference": reference}
	for _, d := range candidates {
		if d.Eligible || !corroborated(d, peers, "candidate", profile) {
			return false
		}
	}
	return true
}
