// Package policygate coordinates routing publication with a trusted enforcement peer.
package policygate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policyexport"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
)

// Version identifies committed policy. Generation zero and an empty digest
// identify the initial deny-all state.
type Version struct {
	Generation uint64
	Digest     string
}

// Receipt binds an acknowledgement to the complete transaction identity.
type Receipt struct {
	Epoch    string
	ID       string
	Previous Version
	Next     Version
}

// Transaction adds an immutable policy export to the receipt identity.
type Transaction struct {
	Receipt
	Snapshot string
}

// Recovery reports the durable baseline for a new epoch.
type Recovery struct {
	Epoch     string
	Committed Version
}

// Peer is supplied by the embedding owner. Implementations must serialize
// epochs, fence stale operations, and honor cancellation. Callbacks must not
// reenter the runtime. Recover must narrow and revoke before acknowledging a
// new epoch. Prepare must narrow to safe permissions for both policies and
// revoke obsolete traffic before acknowledging. Commit may widen only for an
// exact prepared receipt, after durably committing the new version. Errors
// must leave enforcement narrowed.
type Peer interface {
	Recover(context.Context, string) (Recovery, error)
	Prepare(context.Context, Transaction) (Receipt, error)
	Commit(context.Context, Receipt) (Receipt, error)
}

type Gate struct {
	mu      sync.Mutex
	peer    Peer
	router  *routing.Dispatcher
	open    atomic.Pointer[Version]
	epoch   string
	version Version
	stopped bool
}

// StartRuntime starts a portable runtime and commits its initial effective policy.
func StartRuntime(ctx context.Context, c *config.Config, options engine.PortableOptions, router *routing.Dispatcher, peer Peer) (*engine.PortableRuntime, *Gate, error) {
	if peer == nil {
		instance, err := engine.StartPortableRuntime(ctx, c, options)
		return instance, nil, err
	}
	g := &Gate{peer: peer, router: router}
	options.Decider = g
	var instance *engine.PortableRuntime
	err := g.start(ctx, func() error {
		var startErr error
		instance, startErr = engine.StartPortableRuntime(ctx, c, options)
		return startErr
	})
	if err != nil {
		if instance != nil {
			err = errors.Join(err, instance.Close())
		}
		return nil, nil, err
	}
	return instance, g, nil
}

// Ready reports whether routing can use a successfully committed transaction.
func (g *Gate) Ready() bool {
	return g == nil || g.open.Load() != nil
}

func (g *Gate) Decide(inbound, destination string) routing.Decision {
	if version := g.open.Load(); version != nil {
		decision := g.router.Decide(inbound, destination)
		if version == g.open.Load() {
			return decision
		}
	}
	return routing.Decision{Action: "block", Rule: "policy_enforcement", Inbound: inbound, Destination: destination}
}

func (g *Gate) start(ctx context.Context, install func() error) error {
	c, _ := g.router.ActiveConfig()
	g.mu.Lock()
	defer g.mu.Unlock()
	var err error
	g.epoch, g.version, err = g.recover(ctx)
	if err != nil {
		g.stopped = true
		return fmt.Errorf("recover enforcement policy: %w", err)
	}
	return g.change(ctx, &c, install)
}

func (g *Gate) Publisher(ctx context.Context) routing.Publish {
	if g == nil {
		return nil
	}
	return func(c *config.Config, install func() error) error {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.change(ctx, c, install)
	}
}

// Close closes admission and asks the peer to revoke epoch-bound permissions.
func (g *Gate) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stop()
}

func (g *Gate) change(ctx context.Context, c *config.Config, install func() error) error {
	if g.stopped {
		return errors.New("enforcement requires recovery on restart")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.version.Generation == math.MaxUint64 {
		return errors.New("enforcement policy generation exhausted")
	}
	snapshot, err := policyexport.Export(c)
	if err != nil {
		return err
	}
	var envelope struct{ Digest string }
	if err := json.Unmarshal(snapshot, &envelope); err != nil {
		return err
	}
	id := transactionID()
	next := Version{Generation: g.version.Generation + 1, Digest: envelope.Digest}
	receipt := Receipt{Epoch: g.epoch, ID: id, Previous: g.version, Next: next}
	g.open.Store(nil)
	got, err := g.peer.Prepare(ctx, Transaction{Receipt: receipt, Snapshot: string(snapshot)})
	if err != nil {
		return g.fail("prepare enforcement policy", err)
	}
	if got != receipt {
		return g.fail("prepare enforcement policy", errors.New("receipt mismatch"))
	}
	if err := ctx.Err(); err != nil {
		return g.fail("install enforcement policy", err)
	}
	if err := install(); err != nil {
		return g.fail("install enforcement policy", err)
	}
	if err := ctx.Err(); err != nil {
		return g.fail("commit enforcement policy", err)
	}
	got, err = g.peer.Commit(ctx, receipt)
	if err != nil {
		return g.fail("commit enforcement policy", err)
	}
	if got != receipt {
		return g.fail("commit enforcement policy", errors.New("receipt mismatch"))
	}
	if err := ctx.Err(); err != nil {
		return g.fail("commit enforcement policy", err)
	}
	g.version = next
	g.open.Store(&next)
	return nil
}

func (g *Gate) recover(ctx context.Context) (string, Version, error) {
	epoch := transactionID()
	state, err := g.peer.Recover(ctx, epoch)
	if err != nil {
		return "", Version{}, err
	}
	if state.Epoch != epoch || !validVersion(state.Committed) {
		return "", Version{}, errors.New("invalid recovery acknowledgement")
	}
	return epoch, state.Committed, ctx.Err()
}

func (g *Gate) fail(operation string, err error) error {
	return errors.Join(fmt.Errorf("%s: %w", operation, err), g.stop())
}

func (g *Gate) stop() error {
	if g.stopped {
		return nil
	}
	g.stopped = true
	g.open.Store(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := g.recover(ctx); err != nil {
		return fmt.Errorf("revoke enforcement epoch: %w", err)
	}
	return nil
}

func validVersion(v Version) bool {
	if v.Generation == 0 {
		return v.Digest == ""
	}
	digest, ok := strings.CutPrefix(v.Digest, "sha256:")
	bytes, err := hex.DecodeString(digest)
	return ok && err == nil && len(bytes) == 32 && hex.EncodeToString(bytes) == digest
}

func transactionID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
