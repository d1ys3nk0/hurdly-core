// Package candidateroute binds imported identities to outbounds in one engine.
package candidateroute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
	singjson "github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/service"
)

type Candidate struct {
	id       string
	route    *health.Route
	outbound adapter.Outbound
	batch    *Batch
	gate     chan struct{}
}

func (c Candidate) ID() string           { return c.id }
func (c Candidate) Route() *health.Route { return c.route }

type Batch struct {
	mu         sync.RWMutex
	box        *box.Box
	candidates []Candidate
}

func (b *Batch) Candidates() []Candidate {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Candidate(nil), b.candidates...)
}
func (b *Batch) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.box == nil {
		return nil
	}
	err := b.box.Close()
	b.box = nil
	return err
}

// Evaluate shares measurements only through the caller-owned wave monitor. The per-candidate gate
// coalesces identical rounds without serializing unrelated candidates.
func (c Candidate) Evaluate(ctx context.Context, p health.Profile, monitor *health.Monitor) (health.Decision, error) {
	if c.batch == nil || c.route == nil || c.gate == nil {
		return health.Decision{}, errors.New("invalid candidate")
	}
	select {
	case c.gate <- struct{}{}:
		defer func() { <-c.gate }()
	case <-ctx.Done():
		return health.Decision{}, ctx.Err()
	}
	c.batch.mu.RLock()
	defer c.batch.mu.RUnlock()
	if c.batch.box == nil {
		return health.Decision{}, errors.New("candidate batch closed")
	}
	return monitor.Evaluate(ctx, c.route, p, 24*time.Hour)
}

// Open reports whether this candidate's batch is available for qualification.
func (c Candidate) Open() bool {
	if c.batch == nil {
		return false
	}
	c.batch.mu.RLock()
	defer c.batch.mu.RUnlock()
	return c.batch.box != nil
}

// WithOutbound hands a bound outbound to the caller while the batch remains open.
// The callback must arrange its flow synchronously and must not retain the outbound.
func (c Candidate) WithOutbound(fn func(adapter.Outbound)) error {
	if c.batch == nil || c.outbound == nil || fn == nil {
		return errors.New("invalid candidate")
	}
	c.batch.mu.RLock()
	defer c.batch.mu.RUnlock()
	if c.batch.box == nil {
		return errors.New("candidate batch closed")
	}
	fn(c.outbound)
	return nil
}

func (c Candidate) SameBatch(other Candidate) bool { return c.batch != nil && c.batch == other.batch }

// New creates one no-listener engine and binds routes to immutable imported options.
func New(ctx context.Context, candidates []source.Candidate) (*Batch, error) {
	if len(candidates) == 0 || len(candidates) > 4096 {
		return nil, errors.New("invalid candidate batch")
	}
	outbounds := make([]json.RawMessage, 0, len(candidates))
	seen := map[string]bool{}
	for _, c := range candidates {
		sum := sha256.Sum256(c.Options)
		if c.ID != hex.EncodeToString(sum[:]) || seen[c.ID] {
			return nil, errors.New("invalid candidate identity")
		}
		seen[c.ID] = true
		wrapped := append(append([]byte(`{"outbounds":[`), c.Options...), []byte(`]}`)...)
		verified, verifyErr := source.Import(ctx, []source.Input{{Name: "candidate", Data: wrapped}}, source.Options{})
		if verifyErr != nil || len(verified) != 1 || verified[0].ID != c.ID {
			return nil, errors.New("invalid candidate options")
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(c.Options, &obj) != nil || obj == nil || obj["tag"] != nil {
			return nil, errors.New("invalid candidate options")
		}
		tag, _ := json.Marshal("candidate-" + c.ID)
		obj["tag"] = tag
		data, err := json.Marshal(obj)
		if err != nil {
			return nil, errors.New("invalid candidate options")
		}
		outbounds = append(outbounds, data)
	}
	data, err := json.Marshal(struct {
		Outbounds []json.RawMessage `json:"outbounds"`
	}{outbounds})
	if err != nil {
		return nil, err
	}
	ctx = include.Context(service.ExtendContext(ctx))
	options, err := singjson.UnmarshalExtendedContext[option.Options](ctx, data)
	if err != nil {
		return nil, errors.New("invalid candidate options")
	}
	instance, err := box.New(box.Options{Context: ctx, Options: options})
	if err != nil {
		return nil, errors.New("cannot construct candidate batch")
	}
	if err = instance.Start(); err != nil {
		instance.Close()
		return nil, errors.New("cannot start candidate batch")
	}
	b := &Batch{box: instance}
	for _, c := range candidates {
		out, ok := instance.Outbound().Outbound("candidate-" + c.ID)
		if !ok {
			b.Close()
			return nil, errors.New("candidate outbound missing")
		}
		route, e := health.NewRoute(out)
		if e != nil {
			b.Close()
			return nil, e
		}
		b.candidates = append(b.candidates, Candidate{id: c.ID, route: route, outbound: out, batch: b, gate: make(chan struct{}, 1)})
	}
	return b, nil
}
