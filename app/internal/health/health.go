// Package health measures candidate-bound routes and evaluates independent profiles.
package health

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

// Route is bound to a single engine outbound for its lifetime. Recreate it when
// the candidate or its configuration changes, so cached results cannot cross generations.
type Route struct{ outbound adapter.Outbound }

// NewDirectReference creates a monitor-only route using the host network.
// Never expose this route to proxy client selection.
func NewDirectReference() *Route { return &Route{directOutbound{}} }

type directOutbound struct{ adapter.Outbound }

func (directOutbound) Type() string { return "direct" }

func (directOutbound) DialContext(ctx context.Context, network string, address M.Socksaddr) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, address.String())
}

func NewRoute(out adapter.Outbound) (*Route, error) {
	if out == nil {
		return nil, errors.New("missing candidate outbound")
	}
	return &Route{out}, nil
}

type Probe struct {
	URL    string
	Status int
	Bytes  int64
	// Range is a complete HTTP Range header. ContentRange must match exactly when set.
	Range, ContentRange string
	Timeout             time.Duration
}
type Target struct {
	Probe    Probe
	Required bool
}
type UDPProbe struct {
	Address, Request, Expected string
	Timeout                    time.Duration
	Mode                       string
	Strategies                 []string
	Providers                  []UDPProvider
	Rounds, Successes          int
	Interval                   time.Duration
}
type Profile struct {
	Name                                 string
	Rounds, Successes                    int
	Targets                              []Target
	AnyRequired                          bool
	DirectReference                      bool
	DynamicRanking                       bool
	DynamicRankingSwitchThresholdPercent int
	UDP                                  *UDPProbe
}
type Measurement struct {
	OK       bool
	Duration time.Duration
	At       time.Time
	Err      error
}
type Decision struct {
	Eligible     bool
	UDPAvailable bool
	Results      [][]Measurement
	UDPResults   []UDPMeasurement
}

// Assessment distinguishes a confirmed candidate-path failure from an
// inconclusive shared provider or reference failure. The reference must be an
// independent measurement of the same probe taken in the same survey.
type Assessment string

const (
	Healthy             Assessment = "healthy"
	CandidatePathFailed Assessment = "candidate_path_failed"
	Inconclusive        Assessment = "inconclusive"
)

func Compare(candidate, reference Measurement) Assessment {
	if candidate.OK {
		return Healthy
	}
	if reference.OK {
		return CandidatePathFailed
	}
	return Inconclusive
}

type cacheKey struct {
	route *Route
	probe Probe
	round int
}
type Monitor struct {
	mu    sync.Mutex
	cache map[cacheKey]Measurement
}

// Evaluate shares equivalent fresh measurements by candidate, probe and round.
// A failed transfer alone is not proof of node failure: callers must compare an
// independent provider/reference measurement before assigning that cause.
func (m *Monitor) Evaluate(ctx context.Context, route *Route, p Profile, freshness time.Duration) (Decision, error) {
	if route == nil || route.outbound == nil || freshness < 0 {
		return Decision{}, errors.New("invalid profile or route")
	}
	if err := ValidateProfile(p); err != nil {
		return Decision{}, err
	}
	d := Decision{Eligible: true, Results: make([][]Measurement, len(p.Targets))}
	for i, t := range p.Targets {
		successes := 0
		for round := 0; round < p.Rounds; round++ {
			if err := ctx.Err(); err != nil {
				return Decision{}, err
			}
			key := cacheKey{route, t.Probe, round}
			m.mu.Lock()
			v, ok := m.cache[key]
			m.mu.Unlock()
			if !ok || freshness == 0 || time.Since(v.At) >= freshness || time.Since(v.At) < 0 {
				v = measure(ctx, route, t.Probe)
				if ctx.Err() != nil {
					return Decision{}, ctx.Err()
				}
				if freshness > 0 {
					m.mu.Lock()
					if m.cache == nil {
						m.cache = make(map[cacheKey]Measurement)
					}
					if prior, exists := m.cache[key]; !exists || prior.At.Before(v.At) {
						if len(m.cache) >= 1024 && !exists {
							for k := range m.cache {
								delete(m.cache, k)
								break
							}
						}
						m.cache[key] = v
					}
					m.mu.Unlock()
				}
			}
			d.Results[i] = append(d.Results[i], v)
			if v.OK {
				successes++
			}
		}
		if t.Required && !p.AnyRequired && successes < p.Successes {
			d.Eligible = false
		}
	}
	if p.AnyRequired {
		successes := 0
		for round := 0; round < p.Rounds; round++ {
			for i, target := range p.Targets {
				if target.Required && d.Results[i][round].OK {
					successes++
					break
				}
			}
		}
		d.Eligible = successes >= p.Successes
	}
	if p.UDP != nil {
		udp, err := m.EvaluateUDP(ctx, route, p)
		if err != nil {
			return Decision{}, err
		}
		d.UDPAvailable, d.UDPResults = udp.UDPAvailable, udp.UDPResults
	}
	return d, nil
}

// ValidateProfile checks a complete executable profile without probing.
func ValidateProfile(p Profile) error {
	if p.Name == "" || p.Rounds < 1 || p.Rounds > 100 || len(p.Targets) > 100 || p.Successes < 1 || p.Successes > p.Rounds || len(p.Targets) == 0 {
		return errors.New("invalid profile")
	}
	if p.UDP != nil {
		if err := validateUDPProbe(p.UDP); err != nil {
			return err
		}
	}
	required := false
	for _, t := range p.Targets {
		required = required || t.Required
		if err := validate(t.Probe); err != nil {
			return err
		}
	}
	if p.AnyRequired && !required {
		return errors.New("any-required profile needs a required target")
	}
	return nil
}
func validate(p Probe) error {
	u, e := url.Parse(p.URL)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" || p.Status < 100 || p.Status > 599 || p.Bytes < 0 || p.Bytes == math.MaxInt64 || p.Timeout <= 0 || (p.Range == "") != (p.ContentRange == "") {
		return errors.New("invalid probe")
	}
	return nil
}
func identityEncoding(values []string) bool {
	for _, value := range values {
		if !strings.EqualFold(strings.TrimSpace(value), "identity") {
			return false
		}
	}
	return true
}
func measure(ctx context.Context, r *Route, p Probe) Measurement {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, p.Timeout)
	defer cancel()
	transport := &http.Transport{DisableCompression: true, Proxy: nil, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		return r.outbound.DialContext(ctx, network, M.ParseSocksaddr(address))
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL, nil)
	if err == nil {
		req.Header.Set("Accept-Encoding", "identity")
		if p.Range != "" {
			req.Header.Set("Range", p.Range)
		}
		var resp *http.Response
		resp, err = client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode != p.Status || !identityEncoding(resp.Header.Values("Content-Encoding")) || (p.Range != "" && resp.Header.Get("Content-Range") != p.ContentRange) {
				err = errors.New("unexpected response")
			} else {
				var n int64
				n, err = io.Copy(io.Discard, io.LimitReader(resp.Body, p.Bytes+1))
				if err == nil && n != p.Bytes {
					err = fmt.Errorf("unexpected body length: %s", strconv.FormatInt(n, 10))
				}
			}
		}
	}
	return Measurement{OK: err == nil, Duration: time.Since(start), At: start, Err: err}
}

// UDP performs an independent request/reply through the same candidate.
func (r *Route) UDP(ctx context.Context, address string, request, expected []byte, timeout time.Duration) error {
	if r == nil || r.outbound == nil || timeout <= 0 || len(request) == 0 || len(expected) == 0 {
		return errors.New("invalid UDP probe")
	}
	return r.exchangeUDP(ctx, address, request, timeout, func(reply []byte) error {
		if string(reply) != string(expected) {
			return errors.New("unexpected UDP reply")
		}
		return nil
	})
}

// exchangeUDP uses a read deadline because Hysteria2 datagrams do not support
// a combined read/write deadline. Closing the flow also interrupts cancelled probes.
func (r *Route) exchangeUDP(ctx context.Context, address string, request []byte, timeout time.Duration, check func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := r.outbound.DialContext(ctx, "udp", M.ParseSocksaddr(address))
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err = c.SetReadDeadline(deadline); err != nil {
		return err
	}
	if _, err = c.Write(request); err != nil {
		return err
	}
	b := make([]byte, 65535)
	n, err := c.Read(b)
	if err != nil {
		return err
	}
	return check(b[:n])
}
