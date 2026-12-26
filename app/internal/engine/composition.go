package engine

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/pool"
	"github.com/d1ys3nk0/hurdly/app/internal/selection"
	"github.com/d1ys3nk0/hurdly/app/internal/source"
	"github.com/d1ys3nk0/hurdly/app/internal/sourcestate"
	box "github.com/sagernet/sing-box"
)

type runtimePool struct {
	pool       *pool.Pool
	cfg        pool.Config
	candidates []candidateroute.Candidate
	selector   *selection.Selector
}

// PortableRuntime retains bound candidate engines for the lifetime of client flows.
type PortableRuntime struct {
	instance       *box.Box
	batch          *candidateroute.Batch
	pools          map[string]*runtimePool
	once           sync.Once
	closeErr       error
	sourceFailures int
	cancel         context.CancelFunc
	surveys        sync.WaitGroup
}

// StartPortableRuntime imports configured sources and freshly qualifies each pool before serving.
func StartPortableRuntime(ctx context.Context, c *config.Config, options PortableOptions) (*PortableRuntime, error) {
	if err := ValidatePortable(c); err != nil {
		return nil, err
	}
	// Import sources independently so a broken provider does not disable other pools.
	var nodes []source.Candidate
	index := map[string]int{}
	failures := 0
	for _, configured := range c.Sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		inputs, err := sourcestate.InputsFromConfig([]config.Source{configured})
		if err != nil {
			failures++
			continue
		}
		imported, err := source.Import(ctx, inputs, source.Options{})
		if err != nil {
			failures++
			continue
		}
		for _, n := range imported {
			if i, ok := index[n.ID]; ok {
				nodes[i].Membership = append(nodes[i].Membership, n.Membership...)
				continue
			}
			index[n.ID] = len(nodes)
			nodes = append(nodes, n)
		}
	}
	if len(nodes) == 0 {
		return startUnavailable(ctx, c, options, failures)
	}
	batch, err := candidateroute.New(ctx, nodes)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = batch.Close()
		}
	}()
	bound := batch.Candidates()
	byID := map[string]candidateroute.Candidate{}
	for _, v := range bound {
		byID[v.ID()] = v
	}
	profiles := map[string]config.HealthProfile{}
	for _, v := range c.HealthProfiles {
		profiles[v.Name] = v
	}
	r := &PortableRuntime{batch: batch, pools: map[string]*runtimePool{}, sourceFailures: failures}
	selectors := map[string]*selection.Selector{}
	for _, pc := range c.Pools {
		names := map[string]bool{}
		for _, name := range pc.Sources {
			names[name] = true
		}
		var members []candidateroute.Candidate
		for _, n := range nodes {
			for _, m := range n.Membership {
				if names[m.Source] {
					members = append(members, byID[n.ID])
					break
				}
			}
		}
		hp, ok := profiles[pc.HealthProfile]
		if !ok {
			return nil, errors.New("missing pool profile")
		}
		p := new(pool.Pool)
		cfg := pool.Config{Minimum: 1, ActiveLimit: 5, Parallel: 4, SurveyTimeout: 15 * time.Minute, Profile: hp.Profile()}
		mode := pc.Strategy
		if mode == "" {
			mode = "failover"
		}
		sel, err := selection.New(mode, p, members)
		if err != nil {
			return nil, err
		}
		r.pools[pc.Name] = &runtimePool{pool: p, cfg: cfg, candidates: members, selector: sel}
		selectors[pc.Name] = sel
	}
	r.instance, err = startPortable(ctx, c, nil, selectors, options)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	for _, rp := range r.pools {
		r.surveys.Add(1)
		go func(p *runtimePool) { defer r.surveys.Done(); _ = p.pool.Survey(runCtx, p.cfg, p.candidates) }(rp)
	}
	success = true
	return r, nil
}

// startUnavailable keeps explicit direct and block rules available while every
// proxy pool remains closed when source input cannot be imported.
func startUnavailable(ctx context.Context, c *config.Config, options PortableOptions, failures int) (*PortableRuntime, error) {
	instance, err := startPortable(ctx, c, nil, map[string]*selection.Selector{}, options)
	if err != nil {
		return nil, err
	}
	pools := make(map[string]*runtimePool, len(c.Pools))
	for _, configured := range c.Pools {
		pools[configured.Name] = &runtimePool{pool: new(pool.Pool)}
	}
	return &PortableRuntime{instance: instance, pools: pools, sourceFailures: failures}, nil
}

// SourceFailures counts inputs unavailable at startup without exposing source values.
func (r *PortableRuntime) SourceFailures() int { return r.sourceFailures }

// Snapshot returns the latest qualification state for one configured pool.
func (r *PortableRuntime) Snapshot(name string) (pool.Snapshot, error) {
	p := r.pools[name]
	if p == nil {
		return pool.Snapshot{}, errors.New("unknown or unavailable pool")
	}
	return p.pool.Snapshot(), nil
}

// Pin freshly verifies the requested member before changing a manual pool.
func (r *PortableRuntime) Pin(ctx context.Context, poolName, id string) error {
	p := r.pools[poolName]
	if p == nil || p.selector == nil {
		return errors.New("unknown or unavailable pool")
	}
	return p.selector.Pin(ctx, id)
}

// Resurvey refreshes a pool's measurements using its original bound routes.
func (r *PortableRuntime) Resurvey(ctx context.Context, name string) error {
	p := r.pools[name]
	if p == nil || p.selector == nil {
		return errors.New("unknown or unavailable pool")
	}
	return p.pool.Survey(ctx, p.cfg, p.candidates)
}
func (r *PortableRuntime) Close() error {
	r.once.Do(func() {
		r.closeErr = r.instance.Close()
		if r.cancel != nil {
			r.cancel()
		}
		r.surveys.Wait()
		if r.batch != nil {
			if err := r.batch.Close(); r.closeErr == nil {
				r.closeErr = err
			}
		}
	})
	return r.closeErr
}
