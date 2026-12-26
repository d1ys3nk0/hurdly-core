package main

import (
	"context"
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

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
	"github.com/d1ys3nk0/hurdly/app/internal/management"
	"github.com/d1ys3nk0/hurdly/app/internal/pool"
	"github.com/d1ys3nk0/hurdly/app/internal/routing"
)

const defaultControlAddress = "127.0.0.1:8765"

type managedRuntime struct {
	runtime      *engine.PortableRuntime
	path         string
	mu           sync.Mutex
	cfg          *config.Config
	router       *routing.Dispatcher
	hub          *management.Hub
	observed     map[routing.Decision]string
	observedMu   sync.Mutex
	overridePath string
}

func (m *managedRuntime) Decide(inbound, destination string) routing.Decision {
	return m.router.Decide(inbound, destination)
}
func (m *managedRuntime) Snapshot(context.Context) (management.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := management.Snapshot{Running: true, SourceFailures: m.runtime.SourceFailures(), BlockedReasons: m.runtime.BlockedReasons()}
	for _, p := range m.cfg.Policies {
		action := p.DefaultAction
		if action == "" {
			action = "proxy"
		}
		fallback := p.Fallback
		if fallback == "" {
			fallback = "block"
		}
		s.Policies = append(s.Policies, management.Policy{Name: p.Name, DefaultAction: action, KillSwitch: p.KillSwitchEnabled(), Fallback: fallback})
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
				s.Inbounds = append(s.Inbounds, management.InboundPolicy{Name: l.Name, Policy: l.Policy, Pool: l.Pool, KillSwitch: policy.KillSwitchEnabled(), EffectiveFallback: fallback})
			}
		}
	}
	for _, p := range m.cfg.Pools {
		state, err := m.runtime.Snapshot(p.Name)
		if err != nil {
			return s, err
		}
		s.Pools = append(s.Pools, management.Pool{Name: p.Name, Ready: state.State == pool.Ready, Selected: m.runtime.ManualPin(p.Name)})
		for _, v := range state.Active {
			s.Servers = append(s.Servers, management.Server{Name: v.ID, Pool: p.Name, Available: true})
		}
		for _, v := range state.Reserve {
			s.Servers = append(s.Servers, management.Server{Name: v.ID, Pool: p.Name, Available: false})
		}
	}
	return s, nil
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
func (m *managedRuntime) UpdateOverrides(_ context.Context, update management.OverrideUpdate) error {
	if m.overridePath == "" {
		return management.ErrUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.router.Update(update.Policy, update.Rules); err != nil {
		return err
	}
	m.hub.Publish()
	return nil
}
func (m *managedRuntime) Reload(context.Context) error {
	next, err := config.Load(m.path)
	if err != nil {
		return err
	}
	if err = engine.ValidatePortable(next); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	oldCopy, newCopy := *m.cfg, *next
	oldCopy.Policies = nil
	newCopy.Policies = nil
	if !reflect.DeepEqual(oldCopy, newCopy) {
		return errors.New("reload supports policy changes only")
	}
	if err := m.runtime.ReloadPolicy(func(before func()) error { return m.router.ReloadBeforePublish(next, before) }); err != nil {
		return err
	}
	m.cfg = next
	m.hub.Publish()
	return nil
}
func controlSettings() (string, string, error) {
	path := os.Getenv("HURDLY_CONTROL_TOKEN_FILE")
	if path == "" {
		return "", "", errors.New("HURDLY_CONTROL_TOKEN_FILE is required")
	}
	token, err := readTokenFile(path)
	if err != nil {
		return "", "", err
	}
	address := os.Getenv("HURDLY_CONTROL_ADDRESS")
	if address == "" {
		address = defaultControlAddress
	}
	return address, token, nil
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
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(b) > 4096 {
		return "", errors.New("invalid token file")
	}
	token := strings.TrimSpace(string(b))
	if len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return "", errors.New("invalid token")
	}
	return token, nil
}
func startManaged(ctx context.Context, path string, c *config.Config) (*engine.PortableRuntime, func(), error) {
	address, token, err := controlSettings()
	if err != nil {
		return nil, nil, err
	}
	eventsToken := ""
	if eventPath := os.Getenv("HURDLY_EVENTS_TOKEN_FILE"); eventPath != "" {
		eventsToken, err = readTokenFile(eventPath)
		if err != nil {
			return nil, nil, err
		}
		if eventsToken == token {
			return nil, nil, errors.New("event token must differ from control token")
		}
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
	runtime, err := engine.StartPortableRuntime(ctx, c, engine.PortableOptions{Decider: m, OnSelected: func(d routing.Decision, id string) {
		m.observedMu.Lock()
		if len(m.observed) >= 256 {
			m.observed = make(map[routing.Decision]string)
		}
		m.observed[d] = id
		m.observedMu.Unlock()
		hub.Publish()
	}})
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	m.runtime = runtime
	handler, err := management.HandlerWithEvents(token, eventsToken, m, hub)
	if err != nil {
		runtime.Close()
		listener.Close()
		return nil, nil, err
	}
	if startHook != "" {
		if err := (management.Hook{Executable: startHook, Timeout: 5 * time.Second}).Run(ctx); err != nil {
			runtime.Close()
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
		<-watchDone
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
