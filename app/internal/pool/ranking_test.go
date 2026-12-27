package pool

import (
	"context"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestSingleActiveDynamicRankingAcrossSurvey(t *testing.T) {
	for _, tc := range []struct {
		name       string
		challenger time.Duration
		healthy    bool
		want       string
	}{
		{"equal threshold", 300 * time.Millisecond, true, "incumbent"},
		{"strictly below threshold", 299 * time.Millisecond, true, "challenger"},
		{"failed incumbent", 590 * time.Millisecond, false, "challenger"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := new(Pool)
			cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
			cfg.Profile.DynamicRanking = true
			cfg.Profile.DynamicRankingSwitchThresholdPercent = 50
			incumbent, challenger := new(health.Route), new(health.Route)
			candidates := []Candidate{{Source: source.Candidate{ID: "incumbent"}, Route: incumbent}, {Source: source.Candidate{ID: "challenger"}, Route: challenger}}
			survey := func(duration time.Duration, healthy bool) {
				t.Helper()
				err := p.survey(context.Background(), cfg, candidates, func(_ context.Context, route *health.Route, _ health.Profile) (health.Decision, error) {
					if route == incumbent {
						return rankingProbe(600*time.Millisecond, healthy), nil
					}
					return rankingProbe(duration, true), nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			survey(time.Second, true)
			p.SetRankingIncumbent("incumbent")
			survey(tc.challenger, tc.healthy)
			got := p.Snapshot().Active
			if len(got) != 1 || got[0].ID != tc.want {
				t.Fatalf("active = %+v, want %s", got, tc.want)
			}
		})
	}
}

func rankingProbe(duration time.Duration, healthy bool) health.Decision {
	return health.Decision{Eligible: healthy, Results: [][]health.Measurement{{{OK: healthy, Duration: duration}}}}
}

func TestSingleActiveDynamicRankingAcrossRecoveryRounds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		challenger time.Duration
		qualified  bool
		want       string
	}{
		{"equal threshold", 300 * time.Millisecond, true, "incumbent"},
		{"strictly below threshold", 299 * time.Millisecond, true, "challenger"},
		{"unqualified reserve", 299 * time.Millisecond, false, "incumbent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := new(Pool)
			cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
			cfg.Profile.DynamicRanking = true
			cfg.Profile.DynamicRankingSwitchThresholdPercent = 50
			incumbent, challenger := new(health.Route), new(health.Route)
			candidates := []Candidate{{Source: source.Candidate{ID: "incumbent"}, Route: incumbent}, {Source: source.Candidate{ID: "challenger"}, Route: challenger}}
			err := p.survey(context.Background(), cfg, candidates, func(_ context.Context, route *health.Route, _ health.Profile) (health.Decision, error) {
				if route == incumbent {
					return rankingProbe(600*time.Millisecond, true), nil
				}
				return rankingProbe(time.Second, true), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			p.SetRankingIncumbent("incumbent")
			decisions := map[string]health.Decision{
				"incumbent":  rankingProbe(600*time.Millisecond, true),
				"challenger": rankingProbe(tc.challenger, tc.qualified),
			}
			p.RecordCandidateProbe("challenger", rankingProbe(tc.challenger, true))
			for id, decision := range decisions {
				p.RecordCandidateProbe(id, decision)
			}
			p.RankQualified(p.Snapshot().Generation, decisions)
			got := p.Snapshot().Active
			if len(got) != 1 || got[0].ID != tc.want {
				t.Fatalf("active = %+v, want %s", got, tc.want)
			}
		})
	}
}
