package engine

import (
	"cmp"
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/selection"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/d1ys3nk0/hurdly-core/app/internal/sourcestate"
	box "github.com/sagernet/sing-box"
)

type runtimePool struct {
	pool         *pool.Pool
	cfg          pool.Config
	candidates   []candidateroute.Candidate
	selector     *selection.Selector
	recoveryDone chan struct{}
}

// PortableRuntime retains bound candidate engines for the lifetime of client flows.
type PortableRuntime struct {
	mu                sync.RWMutex
	runtimeCtx        context.Context
	closing           bool
	controls          sync.WaitGroup
	instance          *box.Box
	batch             *candidateroute.Batch
	pools             map[string]*runtimePool
	once              sync.Once
	closeErr          error
	sourceFailures    int
	sourceExclusions  source.Report
	sourceLastSuccess time.Time
	cancel            context.CancelFunc
	surveys           sync.WaitGroup
	recoveries        sync.WaitGroup
	recoveryInterval  time.Duration
	drainTimeout      time.Duration
	registry          *selectorRegistry
	blocked           *blockedCounters
	fallbackFlows     *fallbackRegistry
	flows             *flowCounters
	config            *config.Config
	statePath         string
	sourceOptions     source.Options
	generationMu      sync.Mutex
	generationCancel  context.CancelFunc
	liveInventory     map[routeMembership]struct{}
	retirements       sync.WaitGroup
}

// RecoveryLive reports whether each running pool recovery loop has advanced.
func (r *PortableRuntime) RecoveryLive() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, p := range r.pools {
		if p.cfg.SurveyTimeout <= 0 {
			continue
		}
		// One cycle may perform candidate and reference surveys plus replacement and readmission.
		limit := r.recoveryInterval*2 + p.cfg.SurveyTimeout*5
		if !p.pool.RecoveryLive(limit) {
			return false
		}
	}
	return true
}

// StartPortableRuntime starts listeners before loading source data.
func StartPortableRuntime(ctx context.Context, c *config.Config, options PortableOptions) (*PortableRuntime, error) {
	return startPortableRuntimeWithRecoveryInterval(ctx, c, options, time.Minute)
}

func startPortableRuntimeWithRecoveryInterval(ctx context.Context, c *config.Config, options PortableOptions, interval time.Duration) (*PortableRuntime, error) {
	return startPortableRuntimeWithSourceOptions(ctx, c, options, interval, source.Options{})
}

func startPortableRuntimeWithSourceOptions(ctx context.Context, c *config.Config, options PortableOptions, interval time.Duration, sourceOpts source.Options) (*PortableRuntime, error) {
	if interval < time.Second {
		return nil, errors.New("invalid recovery interval")
	}
	if err := ValidatePortable(c); err != nil {
		return nil, err
	}
	registry := &selectorRegistry{values: map[string]*selection.Selector{}}
	counters := &blockedCounters{values: map[string]uint64{}, onChange: options.OnStateChange}
	options.blocked = counters
	options.flows = &flowCounters{}
	options.fallbackFlows = &fallbackRegistry{flows: map[uint64]func(){}, onChange: options.OnStateChange}
	instance, err := startPortable(ctx, c, nil, registry, options)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	r := &PortableRuntime{instance: instance, cancel: cancel, runtimeCtx: runCtx, recoveryInterval: interval, drainTimeout: 30 * time.Second, registry: registry, blocked: counters, fallbackFlows: options.fallbackFlows, flows: options.flows, config: c, statePath: os.Getenv("HURDLY_SOURCE_STATE_FILE"), sourceOptions: sourceOpts, pools: map[string]*runtimePool{}}
	for _, p := range c.Pools {
		r.pools[p.Name] = &runtimePool{pool: new(pool.Pool)}
	}
	r.generationMu.Lock()
	r.surveys.Add(1)
	go func() {
		defer r.surveys.Done()
		r.prepare(runCtx, c, registry, sourceOpts)
		r.generationMu.Unlock()
		if r.statePath != "" && runCtx.Err() == nil {
			r.runSourceRefresh(runCtx)
		}
	}()
	return r, nil
}

func (r *PortableRuntime) prepare(ctx context.Context, c *config.Config, registry *selectorRegistry, sourceOpts source.Options) {
	// Bound concurrent imports; all pools share the resulting candidate batch.
	if len(c.Sources) > 128 {
		r.mu.Lock()
		r.sourceFailures = len(c.Sources)
		r.mu.Unlock()
		return
	}
	if path := r.statePath; path != "" {
		r.prepareWithSourceState(ctx, c, registry, path, sourceOpts)
		return
	}
	type result struct {
		nodes  []source.Candidate
		report source.Report
		err    error
	}
	results := make([]result, len(c.Sources))
	sem := make(chan struct{}, 4)
	var imports sync.WaitGroup
	for i, configured := range c.Sources {
		imports.Add(1)
		go func(i int, configured config.Source) {
			defer imports.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i].err = ctx.Err()
				return
			}
			inputs, err := sourcestate.InputsFromConfig([]config.Source{configured})
			if err == nil {
				opts := sourceOpts
				opts.Report = func(report source.Report) { results[i].report = report }
				results[i].nodes, err = source.Import(ctx, inputs, opts)
			}
			results[i].err = err
		}(i, configured)
	}
	imports.Wait()
	var report source.Report
	for _, result := range results {
		report.Malformed += result.report.Malformed
		report.Unsupported += result.report.Unsupported
	}
	r.mu.Lock()
	r.sourceExclusions = report
	r.mu.Unlock()
	if sourceOpts.Report != nil {
		sourceOpts.Report(report)
	}
	if ctx.Err() != nil {
		return
	}
	var nodes []source.Candidate
	index := map[string]int{}
	failures := 0
	for _, result := range results {
		if result.err != nil {
			failures++
			continue
		}
		for _, n := range result.nodes {
			if i, ok := index[n.ID]; ok {
				nodes[i].Membership = append(nodes[i].Membership, n.Membership...)
			} else {
				index[n.ID] = len(nodes)
				nodes = append(nodes, n)
			}
		}
	}
	r.prepareCandidates(ctx, c, registry, nodes, failures)
}

func (r *PortableRuntime) prepareCandidates(ctx context.Context, c *config.Config, registry *selectorRegistry, nodes []source.Candidate, failures int) {
	if ctx.Err() != nil {
		return
	}
	if len(nodes) == 0 {
		r.mu.Lock()
		r.sourceFailures = failures
		r.mu.Unlock()
		return
	}
	batch, prepared, selectors, err := buildCandidateGeneration(ctx, c, nodes)
	if err != nil {
		return
	}
	generationCtx, cancel := context.WithCancel(ctx)
	generation := newCandidateFlowGeneration(batch.Close, prepared)
	r.mu.Lock()
	r.generationCancel = cancel
	r.liveInventory = candidateInventory(nodes)
	r.batch = batch
	r.sourceFailures = failures
	r.pools = prepared
	registry.mu.Lock()
	registry.values = selectors
	registry.generation = generation
	registry.mu.Unlock()
	r.mu.Unlock()
	var wg sync.WaitGroup
	for _, rp := range prepared {
		wg.Add(1)
		go func(p *runtimePool) {
			defer wg.Done()
			_ = p.pool.Survey(generationCtx, p.cfg, p.candidates)
			if ctx.Err() != nil || p.pool.Snapshot().Generation == 0 {
				return
			}
			p.recoveryDone = make(chan struct{})
			r.recoveries.Add(1)
			go func() {
				defer r.recoveries.Done()
				defer close(p.recoveryDone)
				runPoolRecovery(generationCtx, p, r.recoveryInterval)
			}()
		}(rp)
	}
	wg.Wait()
}

// buildCandidateGeneration creates bound routes and pool selectors without publishing them.
func buildCandidateGeneration(ctx context.Context, c *config.Config, nodes []source.Candidate) (*candidateroute.Batch, map[string]*runtimePool, map[string]*selection.Selector, error) {
	batch, err := candidateroute.New(ctx, nodes)
	if err != nil {
		return nil, nil, nil, errors.New("candidate generation unavailable")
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
	prepared := map[string]*runtimePool{}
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
			return nil, nil, nil, errors.New("candidate generation unavailable")
		}
		p := new(pool.Pool)
		cfg := pool.Config{
			Minimum: 1, ActiveLimit: cmp.Or(pc.ActiveLimit, 5),
			Parallel:      cmp.Or(pc.ProbeParallelism, 4),
			SurveyTimeout: time.Duration(cmp.Or(pc.SurveyTimeoutSeconds, 900)) * time.Second,
			Profile:       hp.Profile(),
		}
		mode := pc.Strategy
		if mode == "" {
			mode = "failover"
		}
		sel, err := selection.New(mode, p, members)
		if err != nil {
			return nil, nil, nil, errors.New("candidate generation unavailable")
		}
		if mode == "sticky" {
			sel.ConfigureSticky(pc.Affinity, pc.StickyStrict, time.Duration(pc.StickyTTLSeconds)*time.Second, pc.StickyMaxEntries)
		}
		prepared[pc.Name] = &runtimePool{pool: p, cfg: cfg, candidates: members, selector: sel}
		selectors[pc.Name] = sel
	}
	if ctx.Err() != nil {
		return nil, nil, nil, errors.New("candidate generation unavailable")
	}
	success = true
	return batch, prepared, selectors, nil
}

// SourceLastSuccess is the most recent successfully published source refresh in this process.
func (r *PortableRuntime) SourceLastSuccess() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sourceLastSuccess
}

// SourceFailures counts inputs unavailable at startup without exposing source values.
func (r *PortableRuntime) SourceFailures() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sourceFailures
}

// Snapshot returns the latest qualification state for one configured pool.
func (r *PortableRuntime) Snapshot(name string) (pool.Snapshot, error) {
	r.mu.RLock()
	p := r.pools[name]
	r.mu.RUnlock()
	if p == nil {
		return pool.Snapshot{}, errors.New("unknown or unavailable pool")
	}
	return p.pool.Snapshot(), nil
}

// RankingStats reports the current dynamic fastest selection without its identity.
func (r *PortableRuntime) RankingStats(name string) (time.Duration, uint64, bool) {
	r.mu.RLock()
	p := r.pools[name]
	r.mu.RUnlock()
	if p == nil || p.selector == nil {
		return 0, 0, false
	}
	return p.selector.RankingStats()
}

// control registers an operation before Close can begin waiting.
func (r *PortableRuntime) control(ctx context.Context, name string) (context.Context, *runtimePool, func(), error) {
	r.mu.Lock()
	p := r.pools[name]
	if r.closing || p == nil || p.selector == nil {
		r.mu.Unlock()
		return nil, nil, nil, errors.New("unknown or unavailable pool")
	}
	r.controls.Add(1)
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.runtimeCtx, cancel)
	r.mu.Unlock()
	return operation, p, func() { stop(); cancel(); r.controls.Done() }, nil
}

// Pin freshly verifies the requested member before changing a manual pool.
func (r *PortableRuntime) Pin(ctx context.Context, poolName, id string) error {
	r.generationMu.Lock()
	defer r.generationMu.Unlock()
	operation, p, done, err := r.control(ctx, poolName)
	if err != nil {
		return err
	}
	defer done()
	return p.selector.Pin(operation, id)
}

// Resurvey refreshes a pool's measurements using its original bound routes.
func (r *PortableRuntime) Resurvey(ctx context.Context, name string) error {
	r.generationMu.Lock()
	defer r.generationMu.Unlock()
	operation, p, done, err := r.control(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	return p.pool.SurveyWithUDPContext(operation, r.runtimeCtx, p.cfg, p.candidates)
}
func (r *PortableRuntime) Close() error {
	r.once.Do(func() {
		r.mu.Lock()
		r.closing = true
		if r.cancel != nil {
			r.cancel()
		}
		r.mu.Unlock()
		r.surveys.Wait()
		r.controls.Wait()
		r.recoveries.Wait()
		r.retirements.Wait()
		for _, p := range r.pools {
			p.pool.CloseUDP()
		}
		r.registry.mu.Lock()
		generation := r.registry.generation
		if generation != nil {
			generation.Seal()
		}
		r.registry.mu.Unlock()
		r.closeErr = r.instance.Close()
		if generation != nil {
			if err := generation.Retire(r.runtimeCtx); r.closeErr == nil {
				r.closeErr = err
			}
		}
	})
	return r.closeErr
}

// ManualPin returns the accepted manual pin for a pool, if any.
func (r *PortableRuntime) ManualPin(name string) string {
	r.mu.RLock()
	p := r.pools[name]
	r.mu.RUnlock()
	if p == nil || p.selector == nil {
		return ""
	}
	return p.selector.ManualPin()
}

// BlockedReasons returns process-lifetime counts without destination information.
func (r *PortableRuntime) BlockedReasons() map[string]uint64 {
	r.blocked.mu.Lock()
	defer r.blocked.mu.Unlock()
	out := make(map[string]uint64, len(r.blocked.values))
	for k, v := range r.blocked.values {
		out[k] = v
	}
	return out
}

// BlockedUDP counts UDP flows blocked during PROXY selection for a pool.
func (r *PortableRuntime) BlockedUDP(name string) uint64 {
	r.blocked.mu.Lock()
	defer r.blocked.mu.Unlock()
	return r.blocked.udp[name]
}

// ReloadPolicy fences fallback registration while a validated routing snapshot is published.
func (r *PortableRuntime) ReloadPolicy(reload func(before func()) error) error {
	f := r.fallbackFlows
	f.gate.Lock()
	defer f.gate.Unlock()
	return reload(func() {
		f.mu.Lock()
		flows := f.flows
		f.flows = map[uint64]func(){}
		if len(flows) > 0 && f.onChange != nil {
			f.onChange()
		}
		f.mu.Unlock()
		for _, closeFlow := range flows {
			closeFlow()
		}
	})
}

// ActiveFlows reports in-flight inbound connections and packet associations.
func (r *PortableRuntime) ActiveFlows() (int64, int64) {
	return r.flows.tcp.Load(), r.flows.udp.Load()
}

// ActiveDirectFlows reports explicit DIRECT and registered fallback flows.
func (r *PortableRuntime) ActiveDirectFlows() (int64, int) {
	r.fallbackFlows.mu.Lock()
	defer r.fallbackFlows.mu.Unlock()
	return r.flows.direct.Load(), len(r.fallbackFlows.flows)
}

// FallbackActivations reports transitions from no active fallback flows to at least one.
func (r *PortableRuntime) FallbackActivations() uint64 {
	r.fallbackFlows.mu.Lock()
	defer r.fallbackFlows.mu.Unlock()
	return r.fallbackFlows.activations
}
