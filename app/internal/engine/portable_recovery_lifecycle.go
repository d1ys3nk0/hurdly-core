package engine

import (
	"context"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/recovery"
)

// runPoolRecovery waits one interval after initial qualification before probing.
func runPoolRecovery(ctx context.Context, p *runtimePool, interval time.Duration) {
	ref := recovery.Reference{}
	if p.cfg.Profile.DirectReference {
		ref = recovery.Reference{Enabled: true, Route: health.NewDirectReference()}
	}
	controller, err := recovery.NewController(p.pool, p.cfg, p.candidates, ref, interval, interval)
	if err != nil {
		return
	}
	p.pool.RecoveryStarted()
	p.pool.RecoveryCompleted()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
	}
	_ = controller.Run(ctx)
}
