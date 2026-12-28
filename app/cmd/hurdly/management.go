package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"

	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policyexport"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policygate"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"github.com/d1ys3nk0/hurdly-core/app/internal/secretinput"
	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
)

const defaultControlAddress = "127.0.0.1:8765"

type managedRuntime struct {
	runtime      *engine.PortableRuntime
	path         string
	mu           sync.Mutex
	cfg          *config.Config
	router       *routing.Dispatcher
	gate         *policygate.Gate
	hub          *management.Hub
	observed     map[routing.Decision]string
	observedMu   sync.Mutex
	overridePath string
}

func (m *managedRuntime) Decide(inbound, destination string) routing.Decision {
	if m.gate != nil {
		return m.gate.Decide(inbound, destination)
	}
	return m.router.Decide(inbound, destination)
}
func (m *managedRuntime) Snapshot(context.Context) (management.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := management.Snapshot{Running: true, SourceFailures: m.runtime.SourceFailures(), BlockedReasons: m.runtime.BlockedReasons()}
	s.ActiveDirect, s.ActiveFallback = m.runtime.ActiveDirectFlows()
	s.FallbackActivations = m.runtime.FallbackActivations()
	for _, p := range m.cfg.Policies {
		action := p.DefaultAction
		if action == "" {
			action = "proxy"
		}
		fallback := p.Fallback
		if fallback == "" {
			fallback = "block"
		}
		s.Policies = append(s.Policies, management.Policy{Name: p.Name, DefaultAction: action, Fallback: fallback})
	}
	for _, l := range m.cfg.Listeners {
		for _, policy := range m.cfg.Policies {
			if policy.Name != l.Policy {
				continue
			}
			for _, pool := range m.cfg.Pools {
				if pool.Name != l.Pool {
					continue
				}
				fallback := "block"
				if engine.AllowsDirectFallback(policy, pool) {
					fallback = "direct"
				}
				s.Inbounds = append(s.Inbounds, management.InboundPolicy{Name: l.Name, Policy: l.Policy, Pool: l.Pool, EffectiveFallback: fallback})
			}
		}
	}
	for _, p := range m.cfg.Pools {
		state, err := m.runtime.Snapshot(p.Name)
		if err != nil {
			return s, err
		}
		poolStatus, servers := poolDiagnostics(p.Name, m.runtime.ManualPin(p.Name), state, m.runtime.BlockedUDP(p.Name))
		s.Pools = append(s.Pools, poolStatus)
		s.Servers = append(s.Servers, servers...)
	}
	return s, nil
}

// ActivePolicy is diagnostic evidence, not an authorization or update handshake.
func (m *managedRuntime) ActivePolicy(context.Context) (management.ActivePolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.gate.Ready() {
		return management.ActivePolicy{}, management.ErrUnavailable
	}
	c, generation := m.router.ActiveConfig()
	snapshot, err := policyexport.Export(&c)
	if err != nil {
		return management.ActivePolicy{}, err
	}
	return management.ActivePolicy{Generation: generation, Snapshot: snapshot}, nil
}

func (m *managedRuntime) RecoveryLive() bool { return m.runtime.RecoveryLive() }

// Metrics reports aggregate values and per-pool ordinals, never configuration labels.
func (m *managedRuntime) Metrics(context.Context) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	type poolMetrics struct {
		Index           int        `json:"index"`
		Ready           bool       `json:"ready"`
		Active          int        `json:"active"`
		Reserve         int        `json:"reserve"`
		ProbeAgeSeconds *float64   `json:"probe_age_seconds"`
		ProbeFailures   uint64     `json:"probe_failures_total"`
		UDP             udpMetrics `json:"udp"`
	}
	type inboundMetrics struct {
		Index             int    `json:"index"`
		EffectiveFallback string `json:"effective_fallback"`
	}
	type watchdogMetrics struct {
		State      watchdog.State  `json:"state"`
		StatusCode int             `json:"status_code,omitempty"`
		Result     watchdog.Result `json:"result,omitempty"`
		AgeSeconds *float64        `json:"age_seconds"`
	}
	type metrics struct {
		FallbackActivations uint64           `json:"fallback_activations_total"`
		ActiveDirect        int64            `json:"active_direct"`
		ActiveFallback      int              `json:"active_fallback"`
		Watchdog            watchdogMetrics  `json:"watchdog"`
		Live                bool             `json:"live"`
		Ready               bool             `json:"ready"`
		Pools               []poolMetrics    `json:"pools"`
		Inbounds            []inboundMetrics `json:"inbounds"`
		Truncated           bool             `json:"truncated"`
		TCP                 int64            `json:"active_tcp"`
		UDP                 int64            `json:"active_udp"`
		Blocked             uint64           `json:"blocked_total"`
		SourceFailures      int              `json:"source_failures"`
		SourceExclusions    int              `json:"source_exclusions"`
	}
	v := metrics{Live: m.RecoveryLive(), Ready: len(m.cfg.Pools) > 0, Pools: make([]poolMetrics, 0, min(len(m.cfg.Pools), 4096)), Inbounds: make([]inboundMetrics, 0, min(len(m.cfg.Listeners), 4096)), Truncated: len(m.cfg.Pools) > 4096 || len(m.cfg.Listeners) > 4096, SourceFailures: m.runtime.SourceFailures()}
	v.SourceExclusions = m.runtime.SourceExclusions()
	v.Watchdog.State = watchdog.Absent
	maxAge := 150 * time.Second
	if raw := os.Getenv("HURDLY_WATCHDOG_MAX_AGE"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 || parsed > 24*time.Hour {
			maxAge = 0
		} else {
			maxAge = parsed
		}
	}
	if path := os.Getenv("HURDLY_WATCHDOG_STATUS_FILE"); path != "" && maxAge > 0 {
		now := time.Now()
		snap, state := watchdog.ReadStatus(path, now, maxAge)
		v.Watchdog.State = state
		if state != watchdog.Absent {
			age := snap.Age(now).Seconds()
			v.Watchdog.AgeSeconds = &age
			v.Watchdog.Result = snap.Result
			if snap.StatusCode >= 100 && snap.StatusCode <= 599 {
				v.Watchdog.StatusCode = snap.StatusCode
			}
		}
	}
	v.TCP, v.UDP = m.runtime.ActiveFlows()
	v.ActiveDirect, v.ActiveFallback = m.runtime.ActiveDirectFlows()
	v.FallbackActivations = m.runtime.FallbackActivations()
	for _, count := range m.runtime.BlockedReasons() {
		v.Blocked += count
	}
	for i, l := range m.cfg.Listeners {
		for _, policy := range m.cfg.Policies {
			if l.Policy != policy.Name {
				continue
			}
			fallback := "block"
			for _, p := range m.cfg.Pools {
				if p.Name == l.Pool && engine.AllowsDirectFallback(policy, p) {
					fallback = "direct"
				}
			}
			if i < 4096 {
				v.Inbounds = append(v.Inbounds, inboundMetrics{Index: i, EffectiveFallback: fallback})
			}
		}
	}
	for i, p := range m.cfg.Pools {
		state, err := m.runtime.Snapshot(p.Name)
		if err != nil {
			return nil, err
		}
		pm := poolMetrics{Index: i, Ready: state.State == pool.Ready, Active: len(state.Active), Reserve: len(state.Reserve), ProbeFailures: state.ProbeFailures, UDP: summarizeUDP(state, m.runtime.BlockedUDP(p.Name))}
		if !state.ProbeCompleted.IsZero() {
			age := time.Since(state.ProbeCompleted).Seconds()
			if age < 0 {
				age = 0
			}
			pm.ProbeAgeSeconds = &age
		}
		if !pm.Ready {
			v.Ready = false
		}
		if i < 4096 {
			v.Pools = append(v.Pools, pm)
		}
	}
	return v, nil
}

func (m *managedRuntime) Select(ctx context.Context, s management.Selection) error {
	err := m.runtime.Pin(ctx, s.Pool, s.Server)
	if err == nil {
		m.hub.Publish()
	}
	return err
}
func (m *managedRuntime) Resurvey(ctx context.Context, p string) error {
	err := m.runtime.Resurvey(ctx, p)
	if err == nil {
		m.hub.Publish()
	}
	return err
}
func (m *managedRuntime) Diagnose(_ context.Context, r management.DiagnosticRequest) (management.Diagnostic, error) {
	d := m.Decide(r.Inbound, r.Destination)
	// Engine observations identify a host or IP across ports, not a particular port.
	// A port-qualified query has a different key and therefore remains unknown.
	m.observedMu.Lock()
	id := m.observed[d]
	m.observedMu.Unlock()
	if id == "" {
		id = "unknown"
	}
	return management.Diagnostic{Inbound: d.Inbound, Route: d.Action, Reason: d.Rule, ObservedExit: id, Reachability: "unknown"}, nil
}
func (m *managedRuntime) UpdateOverrides(ctx context.Context, update management.OverrideUpdate) error {
	if m.overridePath == "" {
		return management.ErrUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.runtime.ReloadPolicy(func(before func()) error {
		return m.router.UpdateWithPublish(update.Policy, update.Rules, before, m.gate.Publisher(ctx))
	}); err != nil {
		return err
	}
	m.hub.Publish()
	return nil
}
func (m *managedRuntime) Reload(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.gate.Ready() {
		return management.ErrUnavailable
	}
	if m.path == "" {
		return errors.New("environment configuration requires a restart")
	}
	next, err := config.Load(m.path)
	if err != nil {
		return err
	}
	if err = engine.ValidatePortable(next); err != nil {
		return err
	}
	if reflect.DeepEqual(m.cfg, next) {
		return nil
	}
	oldCopy, newCopy := *m.cfg, *next
	oldCopy.Policies = nil
	newCopy.Policies = nil
	if !reflect.DeepEqual(oldCopy, newCopy) {
		return errors.New("reload supports policy changes only")
	}
	if err := m.runtime.ReloadPolicy(func(before func()) error { return m.router.ReloadWithPublish(next, before, m.gate.Publisher(ctx)) }); err != nil {
		return err
	}
	m.cfg = next
	m.hub.Publish()
	return nil
}
func controlSettings() (string, string, error) {
	token, err := configuredToken("CONTROL")
	if err != nil {
		return "", "", err
	}
	if token == "" {
		return "", "", errors.New("a HURDLY_CONTROL_TOKEN setting is required")
	}
	address := os.Getenv("HURDLY_CONTROL_ADDRESS")
	if address == "" {
		address = defaultControlAddress
	}
	return address, token, nil
}

const maxTokenSize = 4096

func tokenConfigured(role string) bool {
	prefix := "HURDLY_" + role + "_TOKEN"
	_, plainSet := os.LookupEnv(prefix)
	_, encodedSet := os.LookupEnv(prefix + "_BASE64")
	return os.Getenv(prefix+"_FILE") != "" || plainSet || encodedSet
}

func configuredToken(role string) (string, error) {
	prefix := "HURDLY_" + role + "_TOKEN"
	file := os.Getenv(prefix + "_FILE")
	plain, plainSet := os.LookupEnv(prefix)
	encoded, encodedSet := os.LookupEnv(prefix + "_BASE64")
	if (plainSet && encodedSet) || (file != "" && (plainSet || encodedSet)) {
		return "", fmt.Errorf("multiple %s settings", prefix)
	}
	switch {
	case plainSet:
		return validateToken(plain)
	case encodedSet:
		data, err := secretinput.DecodeBase64(encoded, maxTokenSize)
		if err != nil {
			return "", fmt.Errorf("invalid %s_BASE64", prefix)
		}
		return validateToken(string(data))
	case file != "":
		return readTokenFile(file)
	default:
		return "", nil
	}
}

func readTokenFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("cannot open token file")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return "", errors.New("token file must be private and regular")
	}
	b, err := io.ReadAll(io.LimitReader(f, maxTokenSize+1))
	if err != nil || len(b) > maxTokenSize {
		return "", errors.New("invalid token file")
	}
	return validateToken(string(b))
}

func validateToken(value string) (string, error) {
	token := strings.TrimSpace(value)
	if len(value) > maxTokenSize || len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return "", errors.New("invalid token")
	}
	return token, nil
}

// Only the scrape token can access the aggregate Prometheus view.
func (m *managedRuntime) withScrape(next http.Handler, token string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/prometheus" {
			next.ServeHTTP(w, r)
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "GET required", http.StatusMethodNotAllowed)
			return
		}
		m.mu.Lock()
		pools := m.cfg.Pools
		m.mu.Unlock()
		var body, reserve strings.Builder
		lastSuccess := m.runtime.SourceLastSuccess()
		var lastUnix int64
		if !lastSuccess.IsZero() {
			lastUnix = lastSuccess.Unix()
		}
		fmt.Fprintf(&body, "# TYPE hurdly_source_last_success_timestamp_seconds gauge\nhurdly_source_last_success_timestamp_seconds %d\n", lastUnix)
		live := 0
		if m.RecoveryLive() {
			live = 1
		}
		fmt.Fprintf(&body, "# TYPE hurdly_recovery_live gauge\nhurdly_recovery_live %d\n", live)
		fmt.Fprintf(&body, "# TYPE hurdly_source_failures gauge\nhurdly_source_failures %d\n", m.runtime.SourceFailures())
		fmt.Fprintf(&body, "# TYPE hurdly_source_exclusions gauge\nhurdly_source_exclusions %d\n", m.runtime.SourceExclusions())
		reasons := m.runtime.SourceExclusionReasons()
		fmt.Fprintf(&body, "# TYPE hurdly_source_exclusions_by_reason gauge\nhurdly_source_exclusions_by_reason{reason=\"malformed\"} %d\nhurdly_source_exclusions_by_reason{reason=\"unsupported\"} %d\n", reasons.Malformed, reasons.Unsupported)
		fmt.Fprintln(&body, "# TYPE hurdly_pool_selected_median_seconds gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_selection_available gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_selection_switches_total counter")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_active gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_active gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_blocked_total counter")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_last_success_timestamp_seconds gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_latency_seconds gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_servers gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_exclusions gauge")
		fmt.Fprintln(&body, "# TYPE hurdly_pool_udp_providers gauge")
		fmt.Fprintln(&reserve, "# TYPE hurdly_pool_reserve gauge")
		for i, p := range pools {
			// A configured pool awaiting its first inventory has no admitted members.
			state, _ := m.runtime.Snapshot(p.Name)
			median, switches, available := m.runtime.RankingStats(p.Name)
			availability := 0
			if available {
				availability = 1
			}
			fmt.Fprintf(&body, "hurdly_pool_selected_median_seconds{pool=\"%d\"} %g\n", i, median.Seconds())
			fmt.Fprintf(&body, "hurdly_pool_selection_available{pool=\"%d\"} %d\n", i, availability)
			fmt.Fprintf(&body, "hurdly_pool_selection_switches_total{pool=\"%d\"} %d\n", i, switches)
			fmt.Fprintf(&reserve, "hurdly_pool_reserve{pool=\"%d\"} %d\n", i, len(state.Reserve))
			fmt.Fprintf(&body, "hurdly_pool_active{pool=\"%d\"} %d\n", i, len(state.Active))
			if i < 4096 {
				writeUDPMetrics(&body, i, summarizeUDP(state, m.runtime.BlockedUDP(p.Name)))
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		io.WriteString(w, body.String())
		io.WriteString(w, reserve.String())
	})
}

func startManaged(ctx context.Context, path string, c *config.Config) (*engine.PortableRuntime, func(), error) {
	return startManagedWithEnforcement(ctx, path, c, nil)
}

func startManagedWithEnforcement(ctx context.Context, path string, c *config.Config, peer policygate.Peer) (*engine.PortableRuntime, func(), error) {
	address, token, err := controlSettings()
	if err != nil {
		return nil, nil, err
	}
	eventsToken, err := configuredToken("EVENTS")
	if err != nil {
		return nil, nil, err
	}
	if eventsToken == token {
		return nil, nil, errors.New("event token must differ from control token")
	}
	metricsToken, err := configuredToken("METRICS")
	if err != nil {
		return nil, nil, err
	}
	if metricsToken != "" && (metricsToken == token || metricsToken == eventsToken) {
		return nil, nil, errors.New("metrics token must differ from control and event tokens")
	}
	startHook, stopHook := os.Getenv("HURDLY_HOOK_START"), os.Getenv("HURDLY_HOOK_STOP")
	for _, path := range []string{startHook, stopHook} {
		if path != "" && !filepath.IsAbs(path) {
			return nil, nil, errors.New("hook executable must be absolute")
		}
	}
	listener, err := management.Listen(address)
	if err != nil {
		return nil, nil, err
	}
	router, err := routing.NewDispatcher(c, os.Getenv("HURDLY_OVERRIDES_FILE"))
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	hub, _ := management.NewHub(16, 16)
	m := &managedRuntime{cfg: c, path: path, hub: hub, router: router, overridePath: os.Getenv("HURDLY_OVERRIDES_FILE"), observed: make(map[routing.Decision]string)}
	runtime, gate, err := policygate.StartRuntime(ctx, c, engine.PortableOptions{Decider: router, OnStateChange: hub.Publish, OnSelected: func(d routing.Decision, id string) {
		m.observedMu.Lock()
		if len(m.observed) >= 256 {
			m.observed = make(map[routing.Decision]string)
		}
		m.observed[d] = id
		m.observedMu.Unlock()
		hub.Publish()
	}}, router, peer)
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	m.runtime, m.gate = runtime, gate
	closeGate := func() error {
		if gate != nil {
			return gate.Close()
		}
		return nil
	}
	handler, err := management.HandlerWithEvents(token, eventsToken, m, hub)
	if err != nil {
		err = errors.Join(err, closeGate(), runtime.Close())
		listener.Close()
		return nil, nil, err
	}
	if metricsToken != "" {
		handler = m.withScrape(handler, metricsToken)
	}
	var scrapeListenerCleanup func()
	var scrapeServer *http.Server
	if socketPath := os.Getenv("HURDLY_METRICS_SOCKET"); socketPath != "" {
		if metricsToken == "" || !filepath.IsAbs(socketPath) {
			_ = errors.Join(closeGate(), runtime.Close(), listener.Close())
			return nil, nil, errors.New("metrics socket requires an absolute path and metrics token")
		}
		scrapeListener, cleanup, err := watchdogMetricsListener("", socketPath)
		if err != nil {
			_ = errors.Join(closeGate(), runtime.Close(), listener.Close())
			return nil, nil, err
		}
		scrapeListenerCleanup = cleanup
		scrapeServer = &http.Server{Handler: m.withScrape(http.NotFoundHandler(), metricsToken), ReadHeaderTimeout: 5 * time.Second}
		go scrapeServer.Serve(scrapeListener)
	}
	if startHook != "" {
		if err := (management.Hook{Executable: startHook, Timeout: 5 * time.Second}).Run(ctx); err != nil {
			if scrapeListenerCleanup != nil {
				scrapeServer.Close()
				scrapeListenerCleanup()
			}
			err = errors.Join(err, closeGate(), runtime.Close())
			listener.Close()
			return nil, nil, err
		}
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go server.Serve(listener)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		previous, _ := m.Snapshot(watchCtx)
		for {
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
				current, err := m.Snapshot(watchCtx)
				if err == nil && !reflect.DeepEqual(previous, current) {
					hub.Publish()
					previous = current
				}
			}
		}
	}()
	return runtime, func() {
		cancelWatch()
		server.Close()
		if scrapeListenerCleanup != nil {
			scrapeServer.Close()
			scrapeListenerCleanup()
		}
		<-watchDone
		if err := closeGate(); err != nil {
			fmt.Fprintln(os.Stderr, "warning: enforcement epoch revocation failed")
		}
		if stopHook != "" {
			if err := (management.Hook{Executable: stopHook, Timeout: 5 * time.Second}).Run(context.Background()); err != nil {
				fmt.Fprintln(os.Stderr, "warning: lifecycle hook failed")
			}
		}
	}, nil
}
func control(args []string) error {
	address, token, err := controlSettings()
	if err != nil {
		return err
	}
	client, err := management.NewClient(address, token)
	if err != nil {
		return err
	}
	method, path, body := "GET", "/v1/status", ""
	switch args[0] {
	case "live":
		if len(args) != 1 {
			return errors.New("invalid arguments")
		}
		path = "/v1/live"
	case "status", "pools", "servers":
		if len(args) != 1 {
			return errors.New("invalid arguments")
		}
	case "events":
		if len(args) != 1 {
			return errors.New("invalid arguments")
		}
		path = "/v1/events"
	case "select":
		if len(args) != 3 {
			return errors.New("select requires pool and server")
		}
		method, path = "POST", "/v1/select"
		b, _ := json.Marshal(management.Selection{Pool: args[1], Server: args[2]})
		body = string(b)
	case "resurvey":
		if len(args) != 2 {
			return errors.New("resurvey requires pool")
		}
		method, path = "POST", "/v1/resurvey"
		b, _ := json.Marshal(map[string]string{"pool": args[1]})
		body = string(b)
	case "diagnose":
		if len(args) != 3 {
			return errors.New("diagnose requires inbound and destination")
		}
		method, path = "POST", "/v1/diagnose"
		b, _ := json.Marshal(management.DiagnosticRequest{Inbound: args[1], Destination: args[2]})
		body = string(b)
	case "reload":
		if len(args) != 1 {
			return errors.New("invalid arguments")
		}
		method, path = "POST", "/v1/reload"
	default:
		return errors.New("unknown command")
	}
	ctx, cancel := signalContext()
	defer cancel()
	if path == "/v1/live" {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, 5*time.Second)
		defer stop()
	}
	response, err := client.Do(ctx, method, path, strings.NewReader(body))
	if err != nil {
		return errors.New("control request failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("control request failed: HTTP %d", response.StatusCode)
	}
	_, err = io.Copy(os.Stdout, response.Body)
	return err
}
