package core

import (
	"context"
	"errors"
	"reflect"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"

	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policygate"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

// EnforcementPeer is the trusted in-process enforcement counterpart supplied
// by the embedding owner. See the peer methods for their enforcement duties.
type EnforcementPeer = policygate.Peer

// ErrPolicyRejected can be returned from Prepare when validation failed
// before changing enforcement rules, flows, or the peer's transaction state.
var ErrPolicyRejected = policygate.ErrPolicyRejected

type (
	PolicyVersion     = policygate.Version
	PolicyReceipt     = policygate.Receipt
	PolicyTransaction = policygate.Transaction
	PolicyRecovery    = policygate.Recovery
)

// StartWithEnforcement recovers, prepares and commits the initial portable
// policy before admitting routes. The optional overrides path restores the
// effective policy's persisted overrides before preparation. If the peer has
// committed a prior policy, its digest must match the effective local policy.
// After an interrupted update, reconcile the local configuration and override
// files with the peer's committed policy before restarting.
func StartWithEnforcement(ctx context.Context, c *Config, peer EnforcementPeer, overridesPath string) (*Runtime, error) {
	if c == nil || c.value == nil || peer == nil {
		return nil, errors.New("configuration and enforcement peer are required")
	}
	router, err := routing.NewDispatcher(c.value, overridesPath)
	if err != nil {
		return nil, err
	}
	instance, gate, err := policygate.StartRuntime(ctx, c.value, engine.PortableOptions{}, router, peer)
	if err != nil {
		return nil, err
	}
	return &Runtime{value: instance, gate: gate, router: router, config: c}, nil
}

// PolicyRule is a first-match routing override supplied by the embedding owner.
type PolicyRule = config.Rule

// UpdateOverrides replaces the overrides for a policy on an enforced runtime.
func (r *Runtime) UpdateOverrides(ctx context.Context, policy string, rules []PolicyRule) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gate == nil {
		return errors.New("enforcement peer is required")
	}
	return r.value.ReloadPolicy(func(before func()) error {
		return r.router.UpdateWithPublish(policy, rules, before, r.gate.Publisher(ctx))
	})
}

// ReloadPolicy validates and applies policy-only changes on an enforced runtime.
func (r *Runtime) ReloadPolicy(ctx context.Context, next *Config) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gate == nil {
		return errors.New("enforcement peer is required")
	}
	if !r.gate.Ready() {
		return errors.New("enforcement requires recovery on restart")
	}
	if err := Validate(next); err != nil {
		return err
	}
	if reflect.DeepEqual(r.config.value, next.value) {
		return nil
	}
	oldCopy, newCopy := *r.config.value, *next.value
	oldCopy.Policies = nil
	newCopy.Policies = nil
	if !reflect.DeepEqual(oldCopy, newCopy) {
		return errors.New("reload supports policy changes only")
	}
	if err := r.value.ReloadPolicy(func(before func()) error {
		return r.router.ReloadWithPublish(next.value, before, r.gate.Publisher(ctx))
	}); err != nil {
		return err
	}
	r.config = next
	return nil
}
