package routing

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

// Dispatcher publishes immutable snapshots while flows select routes concurrently.
// Overrides precede policy rules; both lists use first-match precedence.
type Dispatcher struct {
	mu         sync.Mutex
	current    atomic.Pointer[Router]
	base       config.Config
	overrides  map[string][]config.Rule
	path       string
	generation uint64
}

// NewDispatcher restores a previously persisted override set, if present.
func NewDispatcher(c *config.Config, statePath string) (*Dispatcher, error) {
	if c == nil {
		return nil, errors.New("configuration and state path required")
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	d := &Dispatcher{path: statePath, overrides: map[string][]config.Rule{}}
	if err = json.Unmarshal(raw, &d.base); err != nil {
		return nil, err
	}
	var data []byte
	if statePath != "" {
		data, err = os.ReadFile(statePath)
	} else {
		err = os.ErrNotExist
	}
	if err == nil {
		if len(data) > 1<<20 {
			return nil, errors.New("routing state too large")
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err = dec.Decode(&d.overrides); err != nil || d.overrides == nil {
			return nil, errors.New("invalid routing state")
		}
		if err = dec.Decode(new(any)); err != io.EOF {
			return nil, errors.New("invalid routing state")
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read routing state: %w", err)
	}
	r, err := d.compile(d.overrides)
	if err != nil {
		return nil, err
	}
	d.generation++
	r.generation = d.generation
	d.current.Store(r)
	return d, nil
}

func (d *Dispatcher) compile(overrides map[string][]config.Rule) (*Router, error) {
	c := d.base
	c.Policies = append([]config.Policy(nil), d.base.Policies...)
	found := make(map[string]bool)
	for i := range c.Policies {
		p := &c.Policies[i]
		found[p.Name] = true
		p.Rules = append(append([]config.Rule(nil), overrides[p.Name]...), p.Rules...)
	}
	for name := range overrides {
		if !found[name] {
			return nil, errors.New("unknown policy")
		}
	}
	return New(&c)
}

func (d *Dispatcher) Decide(inbound, destination string) Decision {
	return d.current.Load().Decide(inbound, destination)
}

// Update atomically replaces a policy's overrides and persists them before publication.
// An empty list removes the override. Invalid updates leave disk and runtime unchanged.
func (d *Dispatcher) Update(policy string, rules []config.Rule) error {
	return d.UpdateBeforePublish(policy, rules, nil)
}

// UpdateBeforePublish invokes before after validation and persistence, before publication.
func (d *Dispatcher) UpdateBeforePublish(policy string, rules []config.Rule, before func()) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	next := make(map[string][]config.Rule, len(d.overrides)+1)
	for k, v := range d.overrides {
		next[k] = v
	}
	if len(rules) == 0 {
		delete(next, policy)
	} else {
		next[policy] = append([]config.Rule(nil), rules...)
	}
	known := false
	for _, p := range d.base.Policies {
		if p.Name == policy {
			known = true
			break
		}
	}
	if !known {
		return errors.New("unknown policy")
	}
	snapshot, err := d.compile(next)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > 1<<20 {
		return errors.New("routing state too large")
	}
	if d.path != "" {
		if err := writeState(d.path, data); err != nil {
			return err
		}
	}
	if before != nil {
		before()
	}
	d.overrides = next
	d.generation++
	snapshot.generation = d.generation
	d.current.Store(snapshot)
	return nil
}

func writeState(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".routing-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}

// Reload validates a new policy configuration while retaining the override layer.
func (d *Dispatcher) Reload(c *config.Config) error { return d.ReloadBeforePublish(c, nil) }

// ReloadBeforePublish invokes before only after validation and before publishing the new snapshot.
func (d *Dispatcher) ReloadBeforePublish(c *config.Config, before func()) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	var next config.Config
	if err = json.Unmarshal(raw, &next); err != nil {
		return err
	}
	old := d.base
	d.base = next
	snapshot, err := d.compile(d.overrides)
	if err != nil {
		d.base = old
		return err
	}
	if before != nil {
		before()
	}
	d.generation++
	snapshot.generation = d.generation
	d.current.Store(snapshot)
	return nil
}

// ActiveConfig returns an isolated snapshot of the effective rules and its
// process-local generation. The generation is not persistent across restarts.
func (d *Dispatcher) ActiveConfig() (config.Config, uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	raw, _ := json.Marshal(d.base)
	var c config.Config
	_ = json.Unmarshal(raw, &c)
	for i := range c.Policies {
		p := &c.Policies[i]
		p.Rules = append(append([]config.Rule(nil), d.overrides[p.Name]...), p.Rules...)
	}
	return c, d.generation
}
