// Package core validates and runs portable Hurdly configurations.
package core

import (
	"context"
	"errors"
	"sync"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policygate"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

// Config is a portable configuration loaded from a JSON file.
type Config struct{ value *config.Config }

// Load reads a portable configuration and resolves relative source paths against its directory.
func Load(path string) (*Config, error) {
	c, err := config.Load(path)
	if err != nil {
		return nil, err
	}
	return &Config{value: c}, nil
}

// Validate checks whether a loaded configuration can be used by the portable engine.
func Validate(c *Config) error {
	if c == nil || c.value == nil {
		return errors.New("configuration is nil")
	}
	return engine.ValidatePortable(c.value)
}

// Runtime owns the running listeners and background work.
type Runtime struct {
	value  *engine.PortableRuntime
	gate   *policygate.Gate
	router *routing.Dispatcher
	config *Config
	mu     sync.Mutex
}

// Start starts the portable runtime. The caller must close the returned runtime.
func Start(ctx context.Context, c *Config) (*Runtime, error) {
	if c == nil || c.value == nil {
		return nil, errors.New("configuration is nil")
	}
	r, err := engine.StartPortableRuntime(ctx, c.value, engine.PortableOptions{})
	if err != nil {
		return nil, err
	}
	return &Runtime{value: r}, nil
}

// SourceFailures reports the number of sources unavailable at the latest observation.
func (r *Runtime) SourceFailures() int { return r.value.SourceFailures() }

// Close stops the runtime and releases its resources.
func (r *Runtime) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gate != nil {
		return errors.Join(r.gate.Close(), r.value.Close())
	}
	return r.value.Close()
}
