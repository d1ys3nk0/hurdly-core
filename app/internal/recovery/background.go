package recovery

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
)

// Controller periodically rechecks one pool and retries quarantined candidates.
type Controller struct {
	mu                 sync.Mutex
	pool               *pool.Pool
	cfg                pool.Config
	bound              []candidateroute.Candidate
	reference          Reference
	interval, cooldown time.Duration
	next               time.Time
	quarantine         map[string]time.Time
	failedRounds       int
	generation         uint64
}

func NewController(p *pool.Pool, cfg pool.Config, bound []candidateroute.Candidate, ref Reference, interval, cooldown time.Duration) (*Controller, error) {
	if p == nil || interval < time.Second || cooldown < interval || cfg.SurveyTimeout <= 0 || (ref.Enabled && ref.Route == nil) {
		return nil, errors.New("invalid recovery schedule")
	}
	cfg.Profile.Targets = append(cfg.Profile.Targets[:0:0], cfg.Profile.Targets...)
	controller := &Controller{pool: p, cfg: cfg, bound: append([]candidateroute.Candidate(nil), bound...), reference: ref, interval: interval, cooldown: cooldown, quarantine: make(map[string]time.Time)}
	snapshot := p.Snapshot()
	present := make(map[string]bool)
	for _, m := range snapshot.Active {
		present[m.ID] = true
	}
	for _, m := range snapshot.Reserve {
		present[m.ID] = true
	}
	for _, candidate := range bound {
		if !present[candidate.ID()] {
			controller.quarantine[candidate.ID()] = time.Now().Add(cooldown)
		}
	}
	return controller, nil
}

// Step is rate limited even when called manually. A failed or incomplete round
// resets full-loss confirmation and never authorizes client fallback.
func (c *Controller) Step(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if now.Before(c.next) {
		return nil
	}
	c.next = now.Add(c.interval)
	c.pool.RecoveryStarted()
	defer c.pool.RecoveryCompleted()
	skip := make(map[string]bool, len(c.quarantine))
	for id := range c.quarantine {
		skip[id] = true
	}
	before := c.pool.Snapshot()
	res, err := recheck(ctx, c.pool, c.cfg, c.bound, c.reference, skip)
	if err != nil {
		c.failedRounds = 0
		return err
	}
	for _, id := range res.Lost {
		c.quarantine[id] = time.Now().Add(c.cooldown)
	}
	current := c.pool.Snapshot()
	if len(res.Lost) == 0 && len(before.Active) > 0 && current.Generation == before.Generation && res.Complete && res.AllFailed && res.Reference != nil && res.Reference.Eligible {
		if c.generation != before.Generation {
			c.failedRounds = 0
		}
		c.generation = before.Generation
		c.failedRounds++
		if c.failedRounds >= 3 {
			ids := make([]string, 0, len(before.Active))
			for _, m := range before.Active {
				ids = append(ids, m.ID)
			}
			if err = c.pool.ReplaceLost(ctx, c.cfg, c.bound, before.Generation, ids); err != nil {
				c.failedRounds = 0
				return err
			}
			// Confirmed full loss calls for a fresh survey of the entire inventory,
			// including candidates previously placed on cooldown.
			if err = c.pool.Survey(ctx, c.cfg, c.bound); err != nil {
				c.failedRounds = 0
				return err
			}
			qualified := make(map[string]bool)
			snap := c.pool.Snapshot()
			for _, member := range snap.Active {
				qualified[member.ID] = true
			}
			for _, member := range snap.Reserve {
				qualified[member.ID] = true
			}
			for _, candidate := range c.bound {
				if qualified[candidate.ID()] {
					delete(c.quarantine, candidate.ID())
				} else {
					c.quarantine[candidate.ID()] = time.Now().Add(c.cooldown)
				}
			}
			c.failedRounds = 0
		}
	} else {
		c.failedRounds = 0
	}
	readmitCtx, readmitCancel := context.WithTimeout(ctx, c.cfg.SurveyTimeout)
	defer readmitCancel()
	for _, candidate := range c.bound {
		if err := readmitCtx.Err(); err != nil {
			return err
		}
		due, ok := c.quarantine[candidate.ID()]
		if !ok || time.Now().Before(due) {
			continue
		}
		err = c.pool.Readmit(readmitCtx, c.cfg, candidate, c.pool.Snapshot().Generation)
		if err == nil {
			delete(c.quarantine, candidate.ID())
		} else {
			c.quarantine[candidate.ID()] = time.Now().Add(c.cooldown)
			if readmitCtx.Err() != nil {
				return readmitCtx.Err()
			}
		}
	}
	// A reserve may have failed during complete loss. Requalify it before
	// filling a vacancy, without disturbing retained active members.
	snapshot := c.pool.Snapshot()
	for _, m := range snapshot.Reserve {
		if err := readmitCtx.Err(); err != nil {
			return err
		}
		if len(c.pool.Snapshot().Active) >= c.cfg.ActiveLimit {
			break
		}
		if _, waiting := c.quarantine[m.ID]; waiting {
			continue
		}
		for _, candidate := range c.bound {
			if candidate.ID() == m.ID {
				if err := c.pool.Readmit(readmitCtx, c.cfg, candidate, c.pool.Snapshot().Generation); err != nil {
					c.quarantine[m.ID] = time.Now().Add(c.cooldown)
					if readmitCtx.Err() != nil {
						return readmitCtx.Err()
					}
				}
				break
			}
		}
	}
	return nil
}
func (c *Controller) Run(ctx context.Context) error {
	for {
		if err := c.Step(ctx); err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		timer := time.NewTimer(c.interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}
