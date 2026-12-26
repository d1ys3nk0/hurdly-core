package engine

import (
	"context"
	"sync"
)

// flowGeneration retains one candidate batch while flows use it. Publication
// seals the old generation while holding the registry write lock.
type flowGeneration struct {
	mu         sync.Mutex
	sealed     bool
	next       uint64
	flows      map[uint64]func()
	drained    chan struct{}
	closeBatch func() error
	retireOnce sync.Once
	retireErr  error
}

func newFlowGeneration(closeBatch func() error) *flowGeneration {
	return &flowGeneration{flows: make(map[uint64]func()), drained: make(chan struct{}), closeBatch: closeBatch}
}

// Acquire registers the concrete flow abort before the registry read lock is released.
func (g *flowGeneration) Acquire(abort func()) (func(), bool) {
	if abort == nil {
		return nil, false
	}
	g.mu.Lock()
	if g.sealed {
		g.mu.Unlock()
		return nil, false
	}
	g.next++
	id := g.next
	g.flows[id] = abort
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			delete(g.flows, id)
			if g.sealed && len(g.flows) == 0 {
				close(g.drained)
			}
			g.mu.Unlock()
		})
	}, true
}

func (g *flowGeneration) Seal() {
	g.mu.Lock()
	if !g.sealed {
		g.sealed = true
		if len(g.flows) == 0 {
			close(g.drained)
		}
	}
	g.mu.Unlock()
}

// Retire waits for existing flows until ctx expires, aborts remaining flows and
// closes the batch. It must run outside the registry lock. A stuck abort must
// not prevent the batch from being closed after the deadline.
func (g *flowGeneration) Retire(ctx context.Context) error {
	g.retireOnce.Do(func() {
		g.Seal()
		select {
		case <-g.drained:
		case <-ctx.Done():
			g.mu.Lock()
			aborts := make([]func(), 0, len(g.flows))
			for _, abort := range g.flows {
				aborts = append(aborts, abort)
			}
			g.mu.Unlock()
			for _, abort := range aborts {
				go abort()
			}
		}
		if g.closeBatch != nil {
			g.retireErr = g.closeBatch()
		}
	})
	return g.retireErr
}
