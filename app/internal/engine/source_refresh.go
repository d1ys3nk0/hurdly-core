package engine

import (
	"context"
	"errors"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/source"
	"github.com/d1ys3nk0/hurdly/app/internal/sourcestate"
)

// loadSourceSnapshot returns unqualified candidates; the caller must survey them.
func loadSourceSnapshot(ctx context.Context, configured []config.Source, path string, opts source.Options) ([]source.Candidate, int) {
	inputs, err := sourcestate.InputsFromConfig(configured)
	if err != nil {
		return nil, len(configured)
	}
	manager, err := sourcestate.Open(path, inputs, opts)
	if err != nil {
		return nil, len(configured)
	}
	defer manager.Close()
	failures := 0
	if err := manager.Refresh(ctx); err != nil {
		failures = len(configured)
	}
	return manager.Snapshot(), failures
}

// runSourceRefresh periodically reconciles configured source inventory. The
// cache contains validated inventory, not evidence that any route is healthy.
func (r *PortableRuntime) runSourceRefresh(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Minute)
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
func (r *PortableRuntime) RefreshSources(ctx context.Context) error {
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
	if operation.Err() != nil {
		return operation.Err()
	}
	inputs, err := sourcestate.InputsFromConfig(r.config.Sources)
	if err != nil {
		return err
	}
	manager, err := sourcestate.Open(r.statePath, inputs, source.Options{})
	if err != nil {
		return err
	}
	err = manager.Refresh(operation)
	nodes := manager.Snapshot()
	closeErr := manager.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	batch, prepared, selectors, err := buildCandidateGeneration(operation, r.config, nodes)
	if err != nil {
		return err
	}
	generationCtx, generationCancel := context.WithCancel(r.runtimeCtx)
	published := false
	defer func() {
		if !published {
			generationCancel()
			for _, p := range prepared {
				p.pool.CloseUDP()
			}
			_ = batch.Close()
		}
	}()
	for _, p := range prepared {
		if err = p.pool.SurveyWithUDPContext(operation, generationCtx, p.cfg, p.candidates); err != nil {
			return err
		}
		if len(p.pool.Snapshot().Active) == 0 {
			return errors.New("replacement pool has no qualified members")
		}
	}
	if operation.Err() != nil {
		return operation.Err()
	}
	next := newFlowGeneration(batch.Close)
	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		return errors.New("source refresh unavailable")
	}
	r.registry.mu.Lock()
	oldGeneration := r.registry.generation
	for name, selector := range selectors {
		if oldGeneration == nil {
			continue
		}
		old := r.registry.values[name]
		if old == nil || selector.InheritState(old) != nil {
			r.registry.mu.Unlock()
			r.mu.Unlock()
			return errors.New("selection state incompatible")
		}
	}
	oldPools, oldCancel := r.pools, r.generationCancel
	if oldGeneration != nil {
		oldGeneration.Seal()
	}
	r.registry.values, r.registry.generation = selectors, next
	r.pools, r.batch, r.generationCancel = prepared, batch, generationCancel
	r.registry.mu.Unlock()
	r.mu.Unlock()
	published = true
	if oldCancel != nil {
		oldCancel()
	}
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
			for _, p := range oldPools {
				if p.recoveryDone != nil {
					<-p.recoveryDone
				}
				p.pool.CloseUDP()
			}
			deadline, cancel := context.WithTimeout(r.runtimeCtx, r.drainTimeout)
			defer cancel()
			_ = oldGeneration.Retire(deadline)
		}()
	}
	return nil
}
