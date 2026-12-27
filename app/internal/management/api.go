// Package management provides the local, authenticated management protocol.
package management

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

var ErrUnavailable = errors.New("operation unavailable")

type Pool struct {
	Name           string        `json:"name"`
	Ready          bool          `json:"ready"`
	Selected       string        `json:"selected,omitempty"`
	UDPActive      int           `json:"udp_active"`
	UDPBlocked     uint64        `json:"udp_blocked_total"`
	UDPLastSuccess *time.Time    `json:"udp_last_success,omitempty"`
	UDPProviders   []UDPProvider `json:"udp_providers,omitempty"`
}
type Server struct {
	Name         string     `json:"name"`
	Pool         string     `json:"pool"`
	Available    bool       `json:"available"`
	TCPAvailable bool       `json:"tcp_available"`
	UDPAvailable bool       `json:"udp_available"`
	UDP          *UDPStatus `json:"udp,omitempty"`
}
type UDPStatus struct {
	Method         string     `json:"method"`
	State          string     `json:"state"`
	Reason         string     `json:"reason,omitempty"`
	Failures       int        `json:"failures"`
	Successes      int        `json:"successes"`
	Attempts       int        `json:"attempts"`
	LatencySeconds *float64   `json:"latency_seconds,omitempty"`
	LastSuccess    *time.Time `json:"last_success,omitempty"`
	Expires        *time.Time `json:"expires,omitempty"`
}
type UDPProvider struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	State  string `json:"state"`
}
type Policy struct {
	Name          string `json:"name"`
	DefaultAction string `json:"default_action"`
	Fallback      string `json:"fallback"`
}
type InboundPolicy struct {
	Name              string `json:"name"`
	Policy            string `json:"policy"`
	Pool              string `json:"pool"`
	EffectiveFallback string `json:"effective_fallback"`
}
type Snapshot struct {
	FallbackActivations uint64            `json:"fallback_activations_total"`
	ActiveDirect        int64             `json:"active_direct"`
	ActiveFallback      int               `json:"active_fallback"`
	Inbounds            []InboundPolicy   `json:"inbounds"`
	SourceFailures      int               `json:"source_failures"`
	BlockedReasons      map[string]uint64 `json:"blocked_reasons"`
	Policies            []Policy          `json:"policies"`
	Running             bool              `json:"running"`
	Pools               []Pool            `json:"pools"`
	Servers             []Server          `json:"servers"`
}
type ActivePolicy struct {
	Generation uint64          `json:"generation"`
	Snapshot   json.RawMessage `json:"snapshot"`
}

type Selection struct {
	Pool   string `json:"pool"`
	Server string `json:"server"`
}
type OverrideUpdate struct {
	Policy string        `json:"policy"`
	Rules  []config.Rule `json:"rules"`
}

type DiagnosticRequest struct {
	Inbound     string `json:"inbound"`
	Destination string `json:"destination"`
}
type Diagnostic struct {
	Inbound      string `json:"inbound"`
	Reachability string `json:"reachability"`
	ObservedExit string `json:"observed_exit"`
	Route        string `json:"route"`
	Reason       string `json:"reason"`
}

// Backend supplies only public, redacted state. Implementations must not return secrets in fields.
type Backend interface {
	Snapshot(context.Context) (Snapshot, error)
	Select(context.Context, Selection) error
	Resurvey(context.Context, string) error
	Diagnose(context.Context, DiagnosticRequest) (Diagnostic, error)
	Reload(context.Context) error
}

type Event struct {
	Sequence uint64    `json:"sequence"`
	Type     string    `json:"type"`
	Snapshot *Snapshot `json:"snapshot,omitempty"`
}

// Hub sends bounded updates. A slow subscriber is disconnected and must reconnect
// to obtain a fresh snapshot; events are never silently dropped.
type Hub struct {
	mu            sync.Mutex
	sequence      uint64
	subscribers   map[chan Event]bool
	limit, buffer int
}

func NewHub(limit, buffer int) (*Hub, error) {
	if limit < 1 || buffer < 1 {
		return nil, errors.New("subscriber limits must be positive")
	}
	return &Hub{subscribers: make(map[chan Event]bool), limit: limit, buffer: buffer}, nil
}
func (h *Hub) Publish() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sequence++
	event := Event{Sequence: h.sequence, Type: "update"}
	for ch, active := range h.subscribers {
		if !active {
			continue
		}
		select {
		case ch <- event:
		default:
			close(ch)
			h.subscribers[ch] = false
		}
	}
}
func (h *Hub) subscribe() (chan Event, uint64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.subscribers) >= h.limit {
		return nil, 0, false
	}
	ch := make(chan Event, h.buffer)
	h.subscribers[ch] = true
	return ch, h.sequence, true
}
func (h *Hub) unsubscribe(ch chan Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if active, ok := h.subscribers[ch]; ok {
		delete(h.subscribers, ch)
		if active {
			close(ch)
		}
	}
}

// Handler requires a nonempty bearer token and a backend. All endpoints are protected.
func Handler(token string, backend Backend, hub *Hub) (http.Handler, error) {
	return HandlerWithEvents(token, "", backend, hub)
}

// HandlerWithEvents optionally accepts a distinct token for event subscriptions only.
func HandlerWithEvents(token, eventsToken string, backend Backend, hub *Hub) (http.Handler, error) {
	if eventsToken != "" && eventsToken == token {
		return nil, errors.New("event token must differ from control token")
	}
	if token == "" || backend == nil || hub == nil {
		return nil, errors.New("token, backend and event hub are required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/live", func(w http.ResponseWriter, r *http.Request) {
		b, ok := backend.(interface{ RecoveryLive() bool })
		if !ok || !b.RecoveryLive() {
			http.Error(w, "recovery unavailable", http.StatusServiceUnavailable)
			return
		}
		respond(w, map[string]bool{"live": true}, nil)
	})
	mux.HandleFunc("GET /v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		if b, ok := backend.(interface {
			Metrics(context.Context) (any, error)
		}); ok {
			v, err := b.Metrics(r.Context())
			respond(w, v, err)
			return
		}
		respond(w, nil, ErrUnavailable)
	})
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) { s, e := backend.Snapshot(r.Context()); respond(w, s, e) })
	mux.HandleFunc("GET /v1/active-policy", func(w http.ResponseWriter, r *http.Request) {
		b, ok := backend.(interface {
			ActivePolicy(context.Context) (ActivePolicy, error)
		})
		if !ok {
			respond(w, nil, ErrUnavailable)
			return
		}
		v, err := b.ActivePolicy(r.Context())
		respond(w, v, err)
	})
	mux.HandleFunc("POST /v1/select", func(w http.ResponseWriter, r *http.Request) {
		var v Selection
		if !decode(w, r, &v) {
			return
		}
		respond(w, nil, backend.Select(r.Context(), v))
	})
	mux.HandleFunc("POST /v1/resurvey", func(w http.ResponseWriter, r *http.Request) {
		var v struct {
			Pool string `json:"pool"`
		}
		if !decode(w, r, &v) {
			return
		}
		respond(w, nil, backend.Resurvey(r.Context(), v.Pool))
	})
	mux.HandleFunc("POST /v1/diagnose", func(w http.ResponseWriter, r *http.Request) {
		var v DiagnosticRequest
		if !decode(w, r, &v) {
			return
		}
		result, e := backend.Diagnose(r.Context(), v)
		respond(w, result, e)
	})
	mux.HandleFunc("POST /v1/overrides", func(w http.ResponseWriter, r *http.Request) {
		var v OverrideUpdate
		if !decode(w, r, &v) {
			return
		}
		b, ok := backend.(interface {
			UpdateOverrides(context.Context, OverrideUpdate) error
		})
		if !ok {
			respond(w, nil, ErrUnavailable)
			return
		}
		respond(w, nil, b.UpdateOverrides(r.Context(), v))
	})
	mux.HandleFunc("POST /v1/reload", func(w http.ResponseWriter, r *http.Request) { respond(w, nil, backend.Reload(r.Context())) })
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		ch, seq, ok := hub.subscribe()
		if !ok {
			http.Error(w, "subscriber limit reached", http.StatusServiceUnavailable)
			return
		}
		defer hub.unsubscribe(ch)
		s, e := backend.Snapshot(r.Context())
		if e != nil {
			respond(w, nil, e)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		controller := http.NewResponseController(w)
		if controller.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil {
			return
		}
		if enc.Encode(Event{Sequence: seq, Type: "snapshot", Snapshot: &s}) != nil {
			return
		}
		if controller.Flush() != nil || controller.SetWriteDeadline(time.Time{}) != nil {
			return
		}
		for {
			select {
			case <-r.Context().Done():
				return
			case event, ok := <-ch:
				if !ok {
					return
				}
				if controller.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil {
					return
				}
				if enc.Encode(event) != nil {
					return
				}
				if controller.Flush() != nil || controller.SetWriteDeadline(time.Time{}) != nil {
					return
				}
			}
		}
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		provided := strings.TrimPrefix(auth, prefix)
		controlOK := subtle.ConstantTimeCompare([]byte(provided), []byte(token)) == 1
		eventsOK := eventsToken != "" && r.Method == http.MethodGet && r.URL.Path == "/v1/events" && subtle.ConstantTimeCompare([]byte(provided), []byte(eventsToken)) == 1
		if !strings.HasPrefix(auth, prefix) || (!controlOK && !eventsOK) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	defer r.Body.Close()
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	return true
}
func respond(w http.ResponseWriter, v any, err error) {
	if err != nil {
		if errors.Is(err, ErrUnavailable) {
			http.Error(w, "operation unavailable", http.StatusNotImplemented)
		} else {
			http.Error(w, "operation failed", http.StatusInternalServerError)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if v == nil {
		v = struct{}{}
	}
	_ = json.NewEncoder(w).Encode(v)
}

// Listen binds only a literal loopback address. An empty address defaults to IPv4 loopback.
func Listen(address string) (net.Listener, error) {
	if address == "" {
		address = "127.0.0.1:0"
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return nil, errors.New("management address must be a loopback IP")
	}
	return net.Listen("tcp", address)
}

// Client uses a literal loopback endpoint and does not consult HTTP proxy settings.
type Client struct {
	base, token string
	http        *http.Client
}

func NewClient(address, token string) (*Client, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() || token == "" {
		return nil, errors.New("loopback address and token required")
	}
	transport := &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext}
	return &Client{base: "http://" + address, token: token, http: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// Do performs an authenticated request. Caller closes the response body.
func (c *Client) Do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	if !strings.HasPrefix(path, "/v1/") || strings.ContainsAny(path, "?#") {
		return nil, fmt.Errorf("invalid management path")
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	return c.http.Do(req)
}

// Hook is an optional local executable, invoked without a shell or inherited environment.
// Output is discarded and execution is bounded by both Timeout and the caller context.
type Hook struct {
	Executable string
	Args       []string
	Timeout    time.Duration
}

func (h Hook) Run(ctx context.Context) error {
	if !filepath.IsAbs(h.Executable) || h.Timeout <= 0 || h.Timeout > time.Minute {
		return errors.New("hook requires an absolute executable and timeout up to one minute")
	}
	ctx, cancel := context.WithTimeout(ctx, h.Timeout)
	defer cancel()
	if err := runHook(ctx, h.Executable, h.Args); err != nil {
		return errors.New("hook failed")
	}
	return nil
}
