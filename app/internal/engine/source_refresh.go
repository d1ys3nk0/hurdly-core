package engine

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/selection"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/d1ys3nk0/hurdly-core/app/internal/sourcestate"
)

// prepareWithSourceState admits candidates progressively, then commits the
// exact fetched inventory only if every configured pool qualified.
func (r *PortableRuntime) prepareWithSourceState(ctx context.Context, c *config.Config, registry *selectorRegistry, path string, opts source.Options) {
	inputs, err := sourcestate.InputsFromConfig(c.Sources)
	if err != nil {
		r.mu.Lock()
		r.sourceFailures = len(c.Sources)
		r.mu.Unlock()
		return
	}
	manager, err := sourcestate.Open(path, inputs, r.observeSourceExclusions(opts))
	if err != nil {
		r.mu.Lock()
		r.sourceFailures = len(c.Sources)
		r.mu.Unlock()
		return
	}
	defer manager.Close()
	prior := manager.Snapshot()
	var fetched []source.Candidate
	attempted := false
	qualificationFailed := false
	err = manager.RefreshPrepared(ctx, func(nodes []source.Candidate) error {
		attempted = true
		fetched = nodes
		r.prepareCandidates(ctx, c, registry, nodes, 0)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.mu.RLock()
		pools := r.pools
		r.mu.RUnlock()
		for _, p := range pools {
			wait, cancel := context.WithTimeout(ctx, p.cfg.SurveyTimeout)
			qualified := p.pool.WaitForQualification(wait)
			cancel()
			if !qualified {
				qualificationFailed = true
				return errors.New("initial pool has no qualified members")
			}
		}
		return nil
	})
	if err == nil {
		r.mu.Lock()
		r.sourceLastSuccess = time.Now()
		r.mu.Unlock()
	}
	if err != nil {
		if !attempted {
			r.mu.Lock()
			r.sourceFailures = len(c.Sources)
			r.mu.Unlock()
		}
		if !attempted && ctx.Err() == nil {
			r.prepareCandidates(ctx, c, registry, prior, len(c.Sources))
		} else if qualificationFailed && ctx.Err() == nil && len(prior) > 0 && !reflect.DeepEqual(prior, fetched) && !errors.Is(err, sourcestate.ErrDurability) {
			r.restorePriorGeneration(ctx, c, registry, prior)
		}
	}
}

func (p *runtimePool) surveyForPublication(ctx, lifetime context.Context) error {
	err := p.pool.SurveyWithUDPContext(ctx, lifetime, p.cfg, p.candidates)
	if err != nil {
		// A timed out TCP survey may still have a separately qualified UDP route.
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && len(p.pool.ActiveMembers(true)) > 0 {
			return nil
		}
		return err
	}
	wait, cancel := context.WithTimeout(ctx, p.cfg.SurveyTimeout)
	defer cancel()
	if !p.pool.WaitForQualification(wait) {
		return errors.New("replacement pool has no qualified members")
	}
	return nil
}

// restorePriorGeneration only replaces startup's partial generation after every
// pool in the prior inventory passes a fresh survey.
func (r *PortableRuntime) restorePriorGeneration(ctx context.Context, c *config.Config, registry *selectorRegistry, nodes []source.Candidate) {
	batch, prepared, selectors, err := buildCandidateGeneration(ctx, c, nodes)
	if err != nil {
		return
	}
	genCtx, cancel := context.WithCancel(r.runtimeCtx)
	published := false
	defer func() {
		if !published {
			cancel()
			for _, p := range prepared {
				p.pool.CloseUDP()
			}
			_ = batch.Close()
		}
	}()
	for _, p := range prepared {
		if p.surveyForPublication(ctx, genCtx) != nil {
			return
		}
	}
	if ctx.Err() != nil {
		return
	}
	next := newCandidateFlowGeneration(batch.Close, prepared)
	r.mu.Lock()
	if r.closing || ctx.Err() != nil {
		r.mu.Unlock()
		return
	}
	registry.mu.Lock()
	old := registry.generation
	for name, selector := range selectors {
		if old != nil && (registry.values[name] == nil || selector.InheritState(registry.values[name]) != nil) {
			registry.mu.Unlock()
			r.mu.Unlock()
			return
		}
	}
	deadline := time.Now().Add(r.drainTimeout)
	if old != nil {
		old.Seal()
	}
	if r.generationCancel != nil {
		r.generationCancel()
	}
	registry.values, registry.generation = selectors, next
	r.pools, r.batch, r.generationCancel = prepared, batch, cancel
	r.liveInventory = candidateInventory(nodes)
	registry.mu.Unlock()
	r.mu.Unlock()
	published = true
	for _, p := range prepared {
		p.recoveryDone = make(chan struct{})
		r.recoveries.Add(1)
		go func(p *runtimePool) {
			defer r.recoveries.Done()
			defer close(p.recoveryDone)
			runPoolRecovery(genCtx, p, r.recoveryInterval)
		}(p)
	}
	if old != nil {
		r.retirements.Add(1)
		go func() {
			defer r.retirements.Done()
			d, stop := context.WithDeadline(r.runtimeCtx, deadline)
			defer stop()
			_ = old.Retire(d)
		}()
	}
}

// runSourceRefresh periodically reconciles configured source inventory. The
// cache contains validated inventory, not evidence that any route is healthy.
func (r *PortableRuntime) runSourceRefresh(ctx context.Context) {
	ticker := time.NewTicker(r.config.SourceRefreshInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = r.RefreshSources(ctx)
		}
	}
}

// RefreshSources fetches and freshly qualifies a replacement before publishing it.
func (r *PortableRuntime) RefreshSources(ctx context.Context) (result error) {
	r.mu.Lock()
	if r.closing || r.statePath == "" {
		r.mu.Unlock()
		return errors.New("source refresh unavailable")
	}
	r.controls.Add(1)
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.runtimeCtx, cancel)
	r.mu.Unlock()
	defer func() { stop(); cancel(); r.controls.Done() }()
	r.generationMu.Lock()
	defer r.generationMu.Unlock()
	defer func() {
		if result != nil && operation.Err() == nil {
			r.mu.Lock()
			r.sourceFailures = len(r.config.Sources)
			r.mu.Unlock()
		}
	}()
	if operation.Err() != nil {
		return operation.Err()
	}
	inputs, err := sourcestate.InputsFromConfig(r.config.Sources)
	if err != nil {
		return err
	}
	manager, err := sourcestate.Open(r.statePath, inputs, r.observeSourceExclusions(r.sourceOptions))
	if err != nil {
		return err
	}
	var batch *candidateroute.Batch
	var prepared map[string]*runtimePool
	var selectors map[string]*selection.Selector
	generationCtx, generationCancel := context.WithCancel(r.runtimeCtx)
	published := false
	defer func() {
		if !published {
			generationCancel()
			for _, p := range prepared {
				p.pool.CloseUDP()
			}
			if batch != nil {
				_ = batch.Close()
			}
		}
	}()
	locked := false
	var oldGeneration *flowGeneration
	var inventory map[routeMembership]struct{}
	cachedInventory := candidateInventory(manager.Snapshot())
	unchanged := false
	err = manager.RefreshPrepared(operation, func(nodes []source.Candidate) error {
		inventory = candidateInventory(nodes)
		r.mu.RLock()
		unchanged = maps.Equal(r.liveInventory, inventory)
		ready := true
		if unchanged && !maps.Equal(cachedInventory, inventory) {
			// A partially qualified startup generation can be live even if
			// startup retained a different inventory on disk.
			for _, p := range r.pools {
				snapshot := p.pool.Snapshot()
				if len(snapshot.Active) == 0 && len(snapshot.UDPActive) == 0 {
					ready = false
					break
				}
			}
		}
		r.mu.RUnlock()
		if unchanged {
			// Recovery already rechecks the live routes. Keep the existing
			// generation and stream leases while confirming the fetched inventory.
			if !ready {
				return errors.New("live pool has no qualified members")
			}
			return nil
		}
		var prepareErr error
		batch, prepared, selectors, prepareErr = buildCandidateGeneration(operation, r.config, nodes)
		if prepareErr != nil {
			return prepareErr
		}
		for _, p := range prepared {
			if prepareErr = p.surveyForPublication(operation, generationCtx); prepareErr != nil {
				return prepareErr
			}
		}
		r.mu.Lock()
		r.registry.mu.Lock()
		locked = true
		if r.closing || operation.Err() != nil {
			return errors.New("source refresh unavailable")
		}
		oldGeneration = r.registry.generation
		for name, selector := range selectors {
			if oldGeneration == nil {
				continue
			}
			old := r.registry.values[name]
			if old == nil || selector.InheritState(old) != nil {
				return errors.New("selection state incompatible")
			}
		}
		return nil
	})
	closeErr := manager.Close()
	if err != nil && !errors.Is(err, sourcestate.ErrDurability) {
		if locked {
			r.registry.mu.Unlock()
			r.mu.Unlock()
		}
		return err
	}
	// Rename has already published the new snapshot on ErrDurability. Activate
	// the prepared generation too, then report that durability is uncertain.
	publicationErr := err
	if publicationErr == nil {
		publicationErr = closeErr
	}
	if unchanged {
		if publicationErr == nil {
			r.mu.Lock()
			r.sourceLastSuccess = time.Now()
			r.sourceFailures = 0
			r.mu.Unlock()
		}
		return publicationErr
	}
	next := newCandidateFlowGeneration(batch.Close, prepared)
	oldCancel := r.generationCancel
	var retirementDeadline time.Time
	if oldGeneration != nil {
		oldGeneration.Seal()
		retirementDeadline = time.Now().Add(r.drainTimeout)
	}
	if oldCancel != nil {
		oldCancel()
	}
	r.registry.values, r.registry.generation = selectors, next
	r.pools, r.batch, r.generationCancel = prepared, batch, generationCancel
	r.liveInventory = inventory
	if publicationErr == nil {
		r.sourceLastSuccess = time.Now()
		r.sourceFailures = 0
	}
	r.registry.mu.Unlock()
	r.mu.Unlock()
	published = true
	for _, p := range prepared {
		p.recoveryDone = make(chan struct{})
		r.recoveries.Add(1)
		go func(p *runtimePool) {
			defer r.recoveries.Done()
			defer close(p.recoveryDone)
			runPoolRecovery(generationCtx, p, r.recoveryInterval)
		}(p)
	}
	if oldGeneration != nil {
		r.retirements.Add(1)
		go func() {
			defer r.retirements.Done()
			deadline, cancel := context.WithDeadline(r.runtimeCtx, retirementDeadline)
			defer cancel()
			_ = oldGeneration.Retire(deadline)
		}()
	}
	return publicationErr
}

type routeMembership struct {
	id, source string
}

// Candidate IDs cover normalized outbound options, including credentials.
// Only source membership affects pool routing; feed order and labels do not.
func candidateInventory(nodes []source.Candidate) map[routeMembership]struct{} {
	inventory := make(map[routeMembership]struct{}, len(nodes))
	for _, candidate := range nodes {
		for _, membership := range candidate.Membership {
			inventory[routeMembership{candidate.ID, membership.Source}] = struct{}{}
		}
	}
	return inventory
}

// newCandidateFlowGeneration keeps route resources alive until cancelled
// recovery controllers and UDP probes have stopped, independently of flow abort.
func newCandidateFlowGeneration(closeBatch func() error, pools map[string]*runtimePool) *flowGeneration {
	return newFlowGeneration(func() error {
		for _, p := range pools {
			if p.recoveryDone != nil {
				<-p.recoveryDone
			}
			p.pool.CloseUDP()
		}
		return closeBatch()
	})
}
