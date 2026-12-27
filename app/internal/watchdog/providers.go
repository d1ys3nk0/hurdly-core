package watchdog

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

var providerName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,31}$`)

// Provider identifies an independently measured target. Names become metric labels.
type Provider struct {
	Name           string `json:"name"`
	Target         string `json:"target"`
	ExpectedStatus int    `json:"expected_status"`
	ExpectedBytes  int64  `json:"expected_bytes"`
	Range          string `json:"range,omitempty"`
}

func (p Provider) Config(base Config) (Config, error) {
	base.Target, base.ExpectedStatus, base.ExpectedBytes, base.Range = p.Target, p.ExpectedStatus, p.ExpectedBytes, p.Range
	if !providerName.MatchString(p.Name) {
		return base, fmt.Errorf("invalid provider name")
	}
	return base, base.Validate()
}

type measurement struct {
	snapshot Snapshot
	duration time.Duration
}

// Metrics holds bounded provider results and authenticates a Prometheus scrape.
type Metrics struct {
	mu      sync.RWMutex
	token   [32]byte
	samples map[string]measurement
}

func NewMetrics(token string) *Metrics {
	return &Metrics{token: sha256.Sum256([]byte(token)), samples: make(map[string]measurement)}
}
func (m *Metrics) Record(name string, s Snapshot, d time.Duration) {
	if !providerName.MatchString(name) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples[name] = measurement{s, d}
}
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	supplied := sha256.Sum256([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")))
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") || subtle.ConstantTimeCompare(supplied[:], m.token[:]) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodGet || r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.samples))
	for name := range m.samples {
		names = append(names, name)
	}
	sort.Strings(names)
	fmt.Fprintln(w, "# HELP hurdly_watchdog_up Latest independent provider transfer success.\n# TYPE hurdly_watchdog_up gauge")
	for _, name := range names {
		v := m.samples[name]
		up := 0
		if v.snapshot.Result == Success {
			up = 1
		}
		fmt.Fprintf(w, "hurdly_watchdog_up{provider=%q} %d\n", name, up)
	}
	fmt.Fprintln(w, "# HELP hurdly_watchdog_duration_seconds Latest independent provider transfer duration.\n# TYPE hurdly_watchdog_duration_seconds gauge")
	for _, name := range names {
		fmt.Fprintf(w, "hurdly_watchdog_duration_seconds{provider=%q} %g\n", name, m.samples[name].duration.Seconds())
	}
	fmt.Fprintln(w, "# HELP hurdly_watchdog_completed_timestamp_seconds Latest completed provider transfer time.\n# TYPE hurdly_watchdog_completed_timestamp_seconds gauge")
	for _, name := range names {
		fmt.Fprintf(w, "hurdly_watchdog_completed_timestamp_seconds{provider=%q} %g\n", name, float64(m.samples[name].snapshot.CompletedAt.UnixNano())/1e9)
	}
}
