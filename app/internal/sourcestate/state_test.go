package sourcestate

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func TestImporterToPrivateStorage(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	inputs := []source.Input{{Name: "one", Data: []byte("socks://example.invalid:1080#first")}}
	m, err := Open(filepath.Join(dir, "state"), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(m.Snapshot()) != 1 {
		t.Fatal("missing candidate")
	}
	info, err := os.Stat(filepath.Join(dir, "state"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatal("state is not private")
	}
	m.Close()
	restarted, err := Open(filepath.Join(dir, "state"), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if len(restarted.Snapshot()) != 1 {
		t.Fatal("cache not restored")
	}
}

func TestRefreshFailuresAndPinRemoval(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var body atomic.Value
	body.Store("socks://first.invalid:1080")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body.Load().(string))) }))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	inputs := []source.Input{{Name: "one", URL: server.URL}}
	m, err := Open(filepath.Join(dir, "cache"), inputs, source.Options{Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := m.Snapshot()[0].ID
	for _, bad := range []string{"", "invalid", "socks://valid.invalid:1080\ninvalid"} {
		body.Store(bad)
		if m.Refresh(context.Background()) == nil {
			t.Fatal("invalid input accepted")
		}
		if !m.PinPresent(id, "one") {
			t.Fatal("lost previous pin")
		}
	}
	body.Store("socks://second.invalid:1080")
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m.PinPresent(id, "one") {
		t.Fatal("removed pin redirected")
	}
	m.Close()
	changed, err := Open(filepath.Join(dir, "cache"), []source.Input{{Name: "one", URL: server.URL + "/other"}}, source.Options{Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer changed.Close()
	if len(changed.Snapshot()) != 0 {
		t.Fatal("cache reused for changed URL")
	}
}

func TestConcurrentManagerHandoff(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cache")
	first := []source.Input{{Name: "one", Data: []byte("socks://first.invalid:1080")}}
	second := []source.Input{{Name: "one", Data: []byte("socks://second.invalid:1080")}}
	a, err := Open(path, first, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	old := a.Snapshot()[0].ID
	if _, err = Open(path, second, source.Options{}); err == nil {
		t.Fatal("second manager acquired live state")
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := Open(path, second, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err = b.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.ResolvePin(old, "one"); ok {
		t.Fatal("missing pin resolved")
	}
	if b.PinPresent(old, "one") || a.PinPresent(old, "one") {
		t.Fatal("removed pin visible")
	}
}

func TestTimedRefresh(t *testing.T) {
	dir := t.TempDir()
	os.Chmod(dir, 0700)
	var calls atomic.Int32
	var body atomic.Value
	body.Store("socks://first.invalid:1080")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.Write([]byte(body.Load().(string))) }))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	m, err := Open(filepath.Join(dir, "cache"), []source.Input{{Name: "one", URL: server.URL}}, source.Options{Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, 10*time.Millisecond) }()
	defer func() { cancel(); <-done }()
	wait := func(pred func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for !pred() {
			if time.Now().After(deadline) {
				t.Fatal("scheduled refresh did not publish")
			}
			time.Sleep(time.Millisecond)
		}
	}
	wait(func() bool { return len(m.Snapshot()) == 1 })
	initial := m.Snapshot()[0].ID
	body.Store("invalid")
	before := calls.Load()
	wait(func() bool { return calls.Load() > before })
	time.Sleep(30 * time.Millisecond)
	if m.Snapshot()[0].ID != initial {
		t.Fatal("failed scheduled refresh changed snapshot")
	}
	body.Store("socks://second.invalid:1080")
	wait(func() bool { s := m.Snapshot(); return len(s) == 1 && s[0].ID != initial })
}

func TestOversizedRefreshRetainsRestorableSnapshot(t *testing.T) {
	dir := t.TempDir()
	os.Chmod(dir, 0700)
	var body atomic.Value
	body.Store("socks://first.invalid:1080")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body.Load().(string))) }))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	opts := source.Options{Roots: roots}
	inputs := make([]source.Input, 128)
	for i := range inputs {
		inputs[i] = source.Input{Name: fmt.Sprintf("source-%d", i), URL: server.URL}
	}
	path := filepath.Join(dir, "cache")
	m, err := Open(path, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := m.Snapshot()[0].ID
	body.Store("socks://second.invalid:1080#" + strings.Repeat("a", 140000))
	if m.Refresh(context.Background()) == nil {
		t.Fatal("oversized state accepted")
	}
	if m.Snapshot()[0].ID != id {
		t.Fatal("memory changed")
	}
	m.Close()
	restored, err := Open(path, inputs, opts)
	if err != nil || len(restored.Snapshot()) != 1 || restored.Snapshot()[0].ID != id {
		t.Fatal("prior snapshot not restorable")
	}
}

func TestInterruptedTemporaryWriteIsIgnored(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cache")
	in := []source.Input{{Name: "one", Data: []byte("socks://first.invalid:1080")}}
	m, _ := Open(path, in, source.Options{})
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".source-state-interrupted"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	m.Close()
	restored, err := Open(path, in, source.Options{})
	if err != nil || len(restored.Snapshot()) != 1 {
		t.Fatal("interrupted write damaged previous state")
	}
}

func TestPartialWriteFailureRetainsSnapshot(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	in := []source.Input{{Name: "one", Data: []byte("socks://first.invalid:1080")}}
	path := filepath.Join(dir, "cache")
	m, err := Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := m.Snapshot()[0].ID
	m.writeState = func(f *os.File, b []byte) error {
		if _, err := f.Write(b[:len(b)/2]); err != nil {
			return err
		}
		return errors.New("interrupted")
	}
	if m.Refresh(context.Background()) == nil {
		t.Fatal("partial write accepted")
	}
	if m.Snapshot()[0].ID != id {
		t.Fatal("memory changed")
	}
	m.Close()
	restored, err := Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if len(restored.Snapshot()) != 1 || restored.Snapshot()[0].ID != id {
		t.Fatal("prior snapshot lost")
	}
}

func TestDirectorySyncFailureRetainsPublishedState(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	in := []source.Input{{Name: "one", Data: []byte("socks://first.invalid:1080")}}
	path := filepath.Join(dir, "cache")
	m, err := Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m.syncDir = func(string) error { return errors.New("sync failure") }
	if !errors.Is(m.Refresh(context.Background()), ErrDurability) {
		t.Fatal("missing durability error")
	}
	id := m.Snapshot()[0].ID
	m.Close()
	restored, err := Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if len(restored.Snapshot()) != 1 || restored.Snapshot()[0].ID != id {
		t.Fatal("disk and memory disagree")
	}
}

// scriptedOutbound is a controlled candidate route; it never contacts a real host.
type scriptedOutbound struct {
	adapter.Outbound
	target string
}

func (o scriptedOutbound) DialContext(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, o.target)
}

func TestRestoredCandidateRequiresHealthMeasurement(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cache")
	in := []source.Input{{Name: "one", Data: []byte("socks://first.invalid:1080")}}
	m, err := Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := m.Snapshot()[0].ID
	m.Close()
	m, err = Open(path, in, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	candidate, ok := m.ResolvePin(id, "one")
	if !ok || candidate.ID != id {
		t.Fatal("cache not restored")
	}
	var status atomic.Int32
	status.Store(503)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(int(status.Load())); w.Write([]byte("ok")) }))
	defer server.Close()
	route, err := health.NewRoute(scriptedOutbound{target: server.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	profile := health.Profile{Name: "fresh", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	monitor := new(health.Monitor)
	decision, err := monitor.Evaluate(context.Background(), route, profile, 0)
	if err != nil || decision.Eligible {
		t.Fatal("failed check admitted candidate")
	}
	status.Store(200)
	decision, err = monitor.Evaluate(context.Background(), route, profile, 0)
	if err != nil || !decision.Eligible {
		t.Fatal("fresh passing check did not qualify candidate")
	}
}

func TestTolerantRefreshPreservesLastWorkingInventory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var body atomic.Value
	body.Store("socks://first.invalid:1080\nunknown://unsupported.invalid:1234")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body.Load().(string))) }))
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	m, err := Open(filepath.Join(dir, "cache"), []source.Input{{Name: "one", URL: server.URL, SkipInvalid: true}}, source.Options{Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := m.Snapshot()[0].ID
	body.Store("unknown://unsupported.invalid:1234")
	if err := m.Refresh(context.Background()); err == nil {
		t.Fatal("all-invalid refresh accepted")
	}
	if !m.PinPresent(id, "one") {
		t.Fatal("last usable inventory lost")
	}
}

func TestInputsPreserveTolerantSourceSetting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "subscription")
	if err := os.WriteFile(path, []byte("socks://example.invalid:1080\nunknown://example.invalid:1234"), 0600); err != nil {
		t.Fatal(err)
	}
	inputs, err := InputsFromConfig([]config.Source{{Name: "test", Path: path, SkipInvalid: true}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := source.Import(context.Background(), inputs, source.Options{})
	if err != nil || len(got) != 1 {
		t.Fatalf("got %d candidates, error %v", len(got), err)
	}
}

func TestOptInHTTPSubscriptionRefresh(t *testing.T) {
	for _, mode := range []string{"file", "environment"} {
		t.Run(mode, func(t *testing.T) { testHTTPSubscriptionRefresh(t, mode) })
	}
}

func testHTTPSubscriptionRefresh(t *testing.T, mode string) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/secret" || r.URL.RawQuery != "token=fixture%2Bvalue&mode=a%26b" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, "http://127.0.0.1:1234")
	}))
	defer server.Close()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	url := server.URL + "/secret?token=fixture%2Bvalue&mode=a%26b"
	configured := []config.Source{{Name: "s", AllowInsecureHTTP: true}}
	if mode == "environment" {
		t.Setenv("HURDLY_FIXTURE_SOURCE", base64.StdEncoding.EncodeToString([]byte(url)))
		configured[0].EnvBase64 = "HURDLY_FIXTURE_SOURCE"
	} else {
		path := filepath.Join(dir, "source")
		if err := os.WriteFile(path, []byte(url), 0600); err != nil {
			t.Fatal(err)
		}
		configured[0].Path = path
	}
	inputs, err := InputsFromConfig(configured)
	if err != nil {
		t.Fatal(err)
	}
	m, err := Open(filepath.Join(dir, "state"), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("got %d fetches", calls.Load())
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(filepath.Join(dir, "state"), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(restored.Snapshot()) != 1 {
		t.Fatal("cached snapshot was not restored")
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	configured[0].AllowInsecureHTTP = false
	withoutOptIn, err := InputsFromConfig(configured)
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := Open(filepath.Join(dir, "state"), withoutOptIn, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Close()
	if len(blocked.Snapshot()) != 0 {
		t.Fatal("cache restored without HTTP opt-in")
	}
	if err := blocked.Refresh(context.Background()); err == nil {
		t.Fatal("HTTP source accepted without opt-in")
	}
}
