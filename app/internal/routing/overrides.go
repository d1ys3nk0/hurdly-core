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
	effective, err := effectiveConfig(d.base, d.overrides)
	if err != nil {
		return nil, err
	}
	r, err := New(&effective)
	if err != nil {
		return nil, err
	}
	d.generation++
	r.generation = d.generation
	d.current.Store(r)
	return d, nil
}

func effectiveConfig(c config.Config, overrides map[string][]config.Rule) (config.Config, error) {
	c.Policies = append([]config.Policy(nil), c.Policies...)
	found := make(map[string]bool)
	for i := range c.Policies {
		p := &c.Policies[i]
		found[p.Name] = true
		p.Rules = append(append([]config.Rule(nil), overrides[p.Name]...), p.Rules...)
	}
	for name := range overrides {
		if !found[name] {
			return config.Config{}, errors.New("unknown policy")
		}
	}
	return c, nil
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
	return d.UpdateWithPublish(policy, rules, before, nil)
}

// Publish wraps installation of a validated immutable routing snapshot.
type Publish func(*config.Config, func() error) error

// UpdateWithPublish coordinates persistence and routing publication.
func (d *Dispatcher) UpdateWithPublish(policy string, rules []config.Rule, before func(), publish Publish) error {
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
	candidate, err := effectiveConfig(d.base, next)
	if err != nil {
		return err
	}
	snapshot, err := New(&candidate)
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
	var oldData []byte
	var missing bool
	if d.path != "" && publish != nil {
		oldData, err = os.ReadFile(d.path)
		missing = errors.Is(err, os.ErrNotExist)
		if err != nil && !missing {
			return err
		}
	}
	old := d.current.Load()
	installed := false
	err = publishPolicy(publish, &candidate, func() error {
		if d.path != "" {
			if err := writeState(d.path, data); err != nil {
				return err
			}
		}
		d.install(snapshot, before)
		installed = true
		return nil
	})
	if err != nil {
		if installed {
			d.current.Store(old)
			if d.path != "" {
				if missing {
					err = errors.Join(err, os.Remove(d.path))
				} else {
					err = errors.Join(err, writeState(d.path, oldData))
				}
			}
		}
		return err
	}
	d.overrides = next
	d.generation = snapshot.generation
	return nil
}

func publishPolicy(publish Publish, candidate *config.Config, install func() error) error {
	if publish != nil {
		return publish(candidate, install)
	}
	return install()
}

func (d *Dispatcher) install(snapshot *Router, before func()) {
	if before != nil {
		before()
	}
	snapshot.generation = d.generation + 1
	d.current.Store(snapshot)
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
	return d.ReloadWithPublish(c, before, nil)
}

// ReloadWithPublish coordinates validation and routing publication.
func (d *Dispatcher) ReloadWithPublish(c *config.Config, before func(), publish Publish) error {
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
	candidate, err := effectiveConfig(next, d.overrides)
	if err != nil {
		return err
	}
	snapshot, err := New(&candidate)
	if err != nil {
		return err
	}
	old := d.current.Load()
	err = publishPolicy(publish, &candidate, func() error {
		d.install(snapshot, before)
		return nil
	})
	if err != nil {
		d.current.Store(old)
		return err
	}
	d.base = next
	d.generation = snapshot.generation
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
	c, _ = effectiveConfig(c, d.overrides)
	return c, d.generation
}
