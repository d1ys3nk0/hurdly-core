// Package sourcestate maintains private, unqualified source snapshots.
package sourcestate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/secretinput"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

const maxStateBytes = 16 << 20

// ErrDurability reports that publication succeeded but directory synchronization failed.
var ErrDurability = errors.New("source state published but durability uncertain")

var errState = errors.New("source state unavailable")

type record struct {
	Version    int                `json:"version"`
	Identity   string             `json:"identity"`
	Candidates []source.Candidate `json:"candidates"`
}

// Manager serializes refreshes in this process. Snapshots contain secrets and
// are never evidence of health or permission to serve traffic.
type Manager struct {
	mu             sync.Mutex
	lock           *os.File
	closed         bool
	writeState     func(*os.File, []byte) error
	syncDir        func(string) error
	path, identity string
	inputs         []source.Input
	opts           source.Options
	candidates     []source.Candidate
}

// Open restores a snapshot only when the complete set of source identities matches.
func Open(path string, inputs []source.Input, opts source.Options) (*Manager, error) {
	if path == "" || len(inputs) == 0 {
		return nil, errState
	}
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return nil, errState
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, errState
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errState
	}
	path = filepath.Join(dir, filepath.Base(path))
	if info, e := os.Lstat(path); e == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, errState
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, errState
	}
	if lockFile(lock) != nil {
		lock.Close()
		return nil, errState
	}
	success := false
	defer func() {
		if !success {
			lock.Close()
		}
	}()
	copied := make([]source.Input, len(inputs))
	for i, v := range inputs {
		copied[i] = v
		copied[i].Data = append([]byte(nil), v.Data...)
	}
	b, err := json.Marshal(copied)
	if err != nil {
		return nil, errState
	}
	h := sha256.Sum256(b)
	m := &Manager{path: path, identity: hex.EncodeToString(h[:]), inputs: copied, opts: opts, lock: lock}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		success = true
		return m, nil
	}
	if err != nil {
		return nil, errState
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errState
	}
	data, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil || len(data) > maxStateBytes {
		return nil, errState
	}
	var r record
	if json.Unmarshal(data, &r) != nil || r.Version != 1 {
		return nil, errState
	}
	if r.Identity == m.identity {
		if !validCache(r.Candidates, copied) {
			return nil, errState
		}
		m.candidates = clone(r.Candidates)
	}
	success = true
	return m, nil
}

// Snapshot returns an isolated copy. Every candidate requires a fresh health check.
func (m *Manager) Snapshot() []source.Candidate {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.candidates)
}
func clone(c []source.Candidate) []source.Candidate {
	out := make([]source.Candidate, len(c))
	for i, v := range c {
		out[i] = v
		out[i].Options = append([]byte(nil), v.Options...)
		out[i].Membership = append([]source.Membership(nil), v.Membership...)
	}
	return out
}

// Refresh imports all sources before publishing either disk or memory state.
func (m *Manager) Refresh(ctx context.Context) error {
	return m.RefreshPrepared(ctx, nil)
}

// RefreshPrepared validates prospective candidates before committing a snapshot.
// The callback receives an isolated copy and must not call back into this manager.
func (m *Manager) RefreshPrepared(ctx context.Context, prepare func([]source.Candidate) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errState
	}
	nodes, err := source.Import(ctx, m.inputs, m.opts)
	if err != nil || len(nodes) == 0 {
		return errState
	}
	if prepare != nil && prepare(clone(nodes)) != nil {
		return errState
	}
	if ctx.Err() != nil {
		return errState
	}
	data, err := json.Marshal(record{Version: 1, Identity: m.identity, Candidates: nodes})
	if err != nil || len(data) > maxStateBytes {
		return errState
	}
	dir := filepath.Dir(m.path)
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errState
	}
	f, err := os.CreateTemp(dir, ".source-state-*")
	if err != nil {
		return errState
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		if m.writeState != nil {
			err = m.writeState(f, data)
		} else {
			_, err = f.Write(data)
		}
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil || ctx.Err() != nil {
		return errState
	}
	if os.Rename(name, m.path) != nil {
		return errState
	}
	m.candidates = clone(nodes)
	sync := m.syncDir
	if sync == nil {
		sync = syncDirectory
	}
	if sync(dir) != nil {
		return ErrDurability
	}
	return nil
}

// Run refreshes on a timer until cancellation; individual failures retain state.
func (m *Manager) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errState
	}
	_ = m.Refresh(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = m.Refresh(ctx)
		}
	}
}

// InputsFromConfig reads each configured file or Base64 environment payload.
// A single HTTPS URL is a subscription; other content is imported inline.
func InputsFromConfig(sources []config.Source) ([]source.Input, error) {
	inputs := make([]source.Input, 0, len(sources))
	for _, s := range sources {
		b, err := readSource(s)
		if err != nil {
			return nil, errState
		}
		value := strings.TrimSpace(string(b))
		in := source.Input{Name: s.Name, Data: b, SkipInvalid: s.SkipInvalid, AllowInsecureHTTP: s.AllowInsecureHTTP}
		if (strings.HasPrefix(value, "https://") || (s.AllowInsecureHTTP && strings.HasPrefix(value, "http://"))) && !strings.ContainsAny(value, "\r\n") {
			in.URL = value
			in.Data = nil
		}
		inputs = append(inputs, in)
	}
	return inputs, nil
}

func readSource(s config.Source) ([]byte, error) {
	const limit = 1 << 20
	if s.EnvBase64 != "" {
		if s.Path != "" {
			return nil, errState
		}
		return secretinput.DecodeBase64(os.Getenv(s.EnvBase64), limit)
	}
	f, err := openSource(s.Path)
	if err != nil {
		return nil, errState
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	closeErr := f.Close()
	if err != nil || closeErr != nil || len(b) > limit {
		return nil, errState
	}
	return b, nil
}

// PinPresent reports whether the exact pin still belongs to the source. Presence
// alone never establishes eligibility; absence must block the pin.
func (m *Manager) PinPresent(id, sourceName string) bool {
	_, ok := m.ResolvePin(id, sourceName)
	return ok
}

// ResolvePin returns only the exact pinned candidate. A missing result must block;
// a returned candidate still requires fresh qualification.
func (m *Manager) ResolvePin(id, sourceName string) (source.Candidate, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.candidates {
		if c.ID == id {
			for _, member := range c.Membership {
				if member.Source == sourceName {
					return clone([]source.Candidate{c})[0], true
				}
			}
		}
	}
	return source.Candidate{}, false
}

func validCache(nodes []source.Candidate, inputs []source.Input) bool {
	if len(nodes) == 0 {
		return false
	}
	names := map[string]bool{}
	for _, in := range inputs {
		if in.Name == "" || names[in.Name] {
			return false
		}
		names[in.Name] = true
	}
	seen := map[string]bool{}
	for _, n := range nodes {
		if seen[n.ID] || len(n.Membership) == 0 {
			return false
		}
		seen[n.ID] = true
		for _, member := range n.Membership {
			if !names[member.Source] {
				return false
			}
		}
		payload := append([]byte(`{"outbounds":[`), n.Options...)
		payload = append(payload, ']', '}')
		validated, err := source.Import(context.Background(), []source.Input{{Name: "cache", Data: payload}}, source.Options{})
		if err != nil || len(validated) != 1 || validated[0].ID != n.ID {
			return false
		}
	}
	return true
}

// Close releases ownership of the state path. It must be called after stopping Run.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	m.candidates = nil
	if m.lock.Close() != nil {
		return errState
	}
	return nil
}
