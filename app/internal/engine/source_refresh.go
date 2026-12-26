package engine

import (
	"context"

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
