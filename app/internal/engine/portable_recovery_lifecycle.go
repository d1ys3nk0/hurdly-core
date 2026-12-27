package engine

import (
	"context"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/recovery"
)

// runPoolRecovery waits one interval after initial qualification before probing.
func runPoolRecovery(ctx context.Context, p *runtimePool, interval time.Duration) {
	controller, err := recovery.NewController(p.pool, p.cfg, p.candidates, recovery.Reference{}, interval, interval)
	if err != nil {
		return
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
	}
	_ = controller.Run(ctx)
}
