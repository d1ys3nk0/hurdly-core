// Package config loads the portable Hurdly configuration. It does not activate it.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

const MaxSize = 1 << 20

type Source struct {
	Name              string `json:"name"`
	Path              string `json:"path,omitempty"`
	EnvBase64         string `json:"env_base64,omitempty"`
	SkipInvalid       bool   `json:"skip_invalid,omitempty"`
	AllowInsecureHTTP bool   `json:"allow_insecure_http,omitempty"`
}
type HealthProfile struct {
	Name                                 string          `json:"name"`
	Rounds                               int             `json:"rounds"`
	Successes                            int             `json:"successes"`
	Targets                              []HealthTarget  `json:"targets,omitempty"`
	AnyRequired                          bool            `json:"any_required,omitempty"`
	DirectReference                      bool            `json:"direct_reference,omitempty"`
	DynamicRanking                       bool            `json:"dynamic_ranking,omitempty"`
	DynamicRankingSwitchThresholdPercent int             `json:"dynamic_ranking_switch_threshold_percent,omitempty"`
	UDP                                  *HealthUDPProbe `json:"udp,omitempty"`
}

type HealthUDPProbe struct {
	Address         string              `json:"address"`
	Request         string              `json:"request"`
	Expected        string              `json:"expected"`
	TimeoutMS       int                 `json:"timeout_ms,omitempty"`
	Mode            string              `json:"mode,omitempty"`
	Strategies      []string            `json:"strategies,omitempty"`
	Providers       []HealthUDPProvider `json:"providers,omitempty"`
	Rounds          int                 `json:"rounds,omitempty"`
	Successes       int                 `json:"successes,omitempty"`
	IntervalSeconds int                 `json:"interval_seconds,omitempty"`
}

type HealthUDPProvider struct {
	ID      string `json:"id"`
	Method  string `json:"method"`
	Address string `json:"address"`
}

// HealthTarget describes one HTTP transfer. Omitted status, timeout and required
// use 200, five seconds and true respectively.
type HealthTarget struct {
	URL          string `json:"url"`
	Status       int    `json:"status,omitempty"`
	Bytes        int64  `json:"bytes"`
	Range        string `json:"range,omitempty"`
	ContentRange string `json:"content_range,omitempty"`
	TimeoutMS    int    `json:"timeout_ms,omitempty"`
	Required     *bool  `json:"required,omitempty"`
}

func (h HealthProfile) Profile() health.Profile {
	p := health.Profile{Name: h.Name, Rounds: h.Rounds, Successes: h.Successes, AnyRequired: h.AnyRequired, DirectReference: h.DirectReference, DynamicRanking: h.DynamicRanking, DynamicRankingSwitchThresholdPercent: h.DynamicRankingSwitchThresholdPercent}
	if h.UDP != nil {
		timeout := h.UDP.TimeoutMS
		if timeout == 0 {
			timeout = 5000
			if h.UDP.Mode == "auto" {
				timeout = 3000
			}
		}
		p.UDP = &health.UDPProbe{Address: h.UDP.Address, Request: h.UDP.Request, Expected: h.UDP.Expected, Timeout: time.Duration(timeout) * time.Millisecond, Mode: h.UDP.Mode, Strategies: append([]string(nil), h.UDP.Strategies...), Rounds: h.UDP.Rounds, Successes: h.UDP.Successes, Interval: time.Duration(h.UDP.IntervalSeconds) * time.Second}
		for _, provider := range h.UDP.Providers {
			p.UDP.Providers = append(p.UDP.Providers, health.UDPProvider{ID: provider.ID, Method: provider.Method, Address: provider.Address})
		}
		if h.UDP.Mode == "auto" && len(h.UDP.Providers) == 0 {
			p.UDP.Providers = health.DefaultUDPProviders(p.UDP.Strategies)
		}
	}
	for _, t := range h.Targets {
		status := t.Status
		if status == 0 {
			status = 200
		}
		timeout := t.TimeoutMS
		if timeout == 0 {
			timeout = 5000
		}
		required := t.Required == nil || *t.Required
		p.Targets = append(p.Targets, health.Target{Required: required, Probe: health.Probe{URL: t.URL, Status: status, Bytes: t.Bytes, Range: t.Range, ContentRange: t.ContentRange, Timeout: time.Duration(timeout) * time.Millisecond}})
	}
	return p
}

type Pool struct {
	ActiveLimit          int      `json:"active_limit,omitempty"`
	ProbeParallelism     int      `json:"probe_parallelism,omitempty"`
	SurveyTimeoutSeconds int      `json:"survey_timeout_seconds,omitempty"`
	Name                 string   `json:"name"`
	Sources              []string `json:"sources"`
	HealthProfile        string   `json:"health_profile"`
	Affinity             string   `json:"affinity,omitempty"`
	Strategy             string   `json:"strategy,omitempty"`
	StickyStrict         bool     `json:"sticky_strict,omitempty"`
	StickyTTLSeconds     int      `json:"sticky_ttl_seconds,omitempty"`
	StickyMaxEntries     int      `json:"sticky_max_entries,omitempty"`
}
type Rule struct {
	Name         string `json:"name,omitempty"`
	DomainSuffix string `json:"domain_suffix,omitempty"`
	IP           string `json:"ip,omitempty"`
	Domain       string `json:"domain,omitempty"`
	CIDR         string `json:"cidr,omitempty"`
	Action       string `json:"action"`
}

type User struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type Policy struct {
	Name          string `json:"name"`
	DefaultAction string `json:"default_action,omitempty"`
	Rules         []Rule `json:"rules,omitempty"`
	KillSwitch    *bool  `json:"kill_switch,omitempty"`
	Fallback      string `json:"fallback,omitempty"`
}

func (p Policy) KillSwitchEnabled() bool { return p.KillSwitch == nil || *p.KillSwitch }

type UDPRelay struct {
	PortStart        int    `json:"port_start"`
	PortEnd          int    `json:"port_end"`
	AdvertiseAddress string `json:"advertise_address"`
}

// ValidateUDPRelay validates the optional bounded SOCKS relay publication.
func (l Listener) ValidateUDPRelay() error {
	if l.UDPTimeoutSeconds < 0 || l.UDPTimeoutSeconds > 3600 || (l.UDPTimeoutSeconds > 0 && (!l.UDP || (l.Type != "socks5" && l.Type != "tun"))) {
		return errors.New("invalid UDP timeout")
	}
	if l.UDPRelay == nil {
		return nil
	}
	r := l.UDPRelay
	host, _, err := net.SplitHostPort(l.Listen)
	bind, advertised := net.ParseIP(host), net.ParseIP(r.AdvertiseAddress)
	if l.Type != "socks5" || !l.UDP || err != nil || bind == nil || advertised == nil || advertised.IsUnspecified() || advertised.IsMulticast() || (!advertised.IsGlobalUnicast() && !advertised.IsLoopback()) || (bind.To4() == nil) != (advertised.To4() == nil) || r.PortStart < 1 || r.PortEnd > 65535 || r.PortEnd < r.PortStart || r.PortEnd-r.PortStart >= 256 {
		return errors.New("invalid UDP relay")
	}
	return nil
}

type Listener struct {
	Name              string    `json:"name"`
	Type              string    `json:"type"`
	Listen            string    `json:"listen"`
	Pool              string    `json:"pool"`
	Policy            string    `json:"policy"`
	Authentication    bool      `json:"authentication,omitempty"`
	UDP               bool      `json:"udp,omitempty"`
	UDPRelay          *UDPRelay `json:"udp_relay,omitempty"`
	UDPTimeoutSeconds int       `json:"udp_timeout_seconds,omitempty"`
	Users             []User    `json:"users,omitempty"`
	AllowedSources    []string  `json:"allowed_sources,omitempty"`
	TUNAddress        []string  `json:"tun_address,omitempty"`
	TUNRoutes         []string  `json:"tun_routes,omitempty"`
}
type Config struct {
	SourceRefreshIntervalSeconds int             `json:"source_refresh_interval_seconds,omitempty"`
	Sources                      []Source        `json:"sources"`
	HealthProfiles               []HealthProfile `json:"health_profiles"`
	Pools                        []Pool          `json:"pools"`
	Policies                     []Policy        `json:"policies"`
	Listeners                    []Listener      `json:"listeners"`
}

// SourceRefreshInterval returns the shared source refresh period.
func (c *Config) SourceRefreshInterval() time.Duration {
	if c.SourceRefreshIntervalSeconds <= 0 {
		return 15 * time.Minute
	}
	return time.Duration(c.SourceRefreshIntervalSeconds) * time.Second
}

// Load bounds input, rejects malformed or ambiguous JSON and resolves source paths
// against the configuration file's directory. Diagnostics never include input values.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open configuration")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxSize+1))
	if err != nil || len(data) > MaxSize {
		return nil, errors.New("cannot read configuration or size limit exceeded")
	}
	return Parse(data, filepath.Dir(path))
}

// Parse validates a portable configuration and resolves relative source paths against dir.
func Parse(data []byte, dir string) (*Config, error) {
	if len(data) > MaxSize {
		return nil, errors.New("configuration size limit exceeded")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if err := scan(d, 0); err != nil {
		return nil, errors.New("invalid or ambiguous JSON")
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errors.New("invalid or trailing JSON")
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	var c Config
	if err := d.Decode(&c); err != nil {
		return nil, errors.New("invalid configuration fields")
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, errors.New("cannot resolve configuration directory")
	}
	for i := range c.Sources {
		if c.Sources[i].Path != "" && !filepath.IsAbs(c.Sources[i].Path) {
			c.Sources[i].Path = filepath.Join(dir, c.Sources[i].Path)
		}
	}
	return &c, nil
}

func scan(d *json.Decoder, depth int) error {
	if depth > 64 {
		return errors.New("depth")
	}
	t, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			k, err := d.Token()
			if err != nil {
				return err
			}
			key, ok := k.(string)
			if !ok {
				return errors.New("key")
			}
			for prior := range seen {
				if strings.EqualFold(prior, key) {
					return errors.New("duplicate")
				}
			}
			if seen[key] {
				return errors.New("duplicate")
			}
			seen[key] = true
			if err := scan(d, depth+1); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	case '[':
		for d.More() {
			if err := scan(d, depth+1); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	default:
		return errors.New("delimiter")
	}
}

func (c *Config) validate() error {
	invalid := func(section string) error { return fmt.Errorf("invalid %s configuration", section) }
	if c.SourceRefreshIntervalSeconds < 0 || c.SourceRefreshIntervalSeconds > 86400 {
		return invalid("source refresh interval")
	}
	sources := map[string]bool{}
	profiles := map[string]bool{}
	pools := map[string]Pool{}
	policies := map[string]bool{}
	names := map[string]bool{}
	type endpoint struct {
		ip   net.IP
		port int
	}
	var addresses []endpoint
	tunSeen := false
	for i, s := range c.Sources {
		if s.Name == "" || sources[s.Name] {
			return fmt.Errorf("sources[%d]: missing or duplicate name", i)
		}
		if (s.Path == "") == (s.EnvBase64 == "") || strings.ContainsAny(s.EnvBase64, "=\x00") {
			return fmt.Errorf("sources[%d]: specify exactly one path or env_base64", i)
		}
		sources[s.Name] = true
	}
	for i, h := range c.HealthProfiles {
		if h.Name == "" || profiles[h.Name] || h.Rounds < 1 || h.Rounds > 100 || len(h.Targets) > 100 || h.Successes < 1 || h.Successes > h.Rounds {
			return fmt.Errorf("health_profiles[%d]: invalid name or success threshold", i)
		}
		if h.DynamicRankingSwitchThresholdPercent < 0 || h.DynamicRankingSwitchThresholdPercent >= 100 {
			return fmt.Errorf("health_profiles[%d]: invalid dynamic ranking switch threshold", i)
		}
		for _, target := range h.Targets {
			if target.TimeoutMS < 0 || target.TimeoutMS > 600000 {
				return fmt.Errorf("health_profiles[%d]: invalid targets", i)
			}
		}
		if h.UDP != nil && (h.UDP.TimeoutMS < 0 || h.UDP.TimeoutMS > 600000 || h.UDP.IntervalSeconds < 0 || h.UDP.IntervalSeconds > 86400) {
			return fmt.Errorf("health_profiles[%d]: invalid UDP probe", i)
		}
		if len(h.Targets) > 0 || h.UDP != nil {
			if err := health.ValidateProfile(h.Profile()); err != nil {
				return fmt.Errorf("health_profiles[%d]: invalid targets", i)
			}
		}
		profiles[h.Name] = true
	}
	for i, p := range c.Pools {
		if p.Name == "" || pools[p.Name].Name != "" {
			return fmt.Errorf("pools[%d]: missing or duplicate name", i)
		}
		if !profiles[p.HealthProfile] {
			return fmt.Errorf("pools[%d]: unknown health profile reference", i)
		}
		if len(p.Sources) == 0 {
			return fmt.Errorf("pools[%d]: source list is empty", i)
		}
		seen := map[string]bool{}
		for _, s := range p.Sources {
			if !sources[s] {
				return fmt.Errorf("pools[%d]: unknown source reference", i)
			}
			if seen[s] {
				return fmt.Errorf("pools[%d]: duplicate source reference", i)
			}
			seen[s] = true
		}
		switch p.Strategy {
		case "", "failover", "fastest", "round-robin", "manual", "least-connections", "weighted", "sticky":
		default:
			return fmt.Errorf("pools[%d]: invalid strategy", i)
		}
		if p.ActiveLimit < 0 || p.ActiveLimit > 4096 || p.ProbeParallelism < 0 || p.ProbeParallelism > 100 || p.SurveyTimeoutSeconds < 0 || p.SurveyTimeoutSeconds > 86400 {
			return fmt.Errorf("pools[%d]: invalid survey limits", i)
		}
		if p.StickyTTLSeconds < 0 || p.StickyTTLSeconds > 86400 || p.StickyMaxEntries < 0 || p.StickyMaxEntries > 100000 {
			return fmt.Errorf("pools[%d]: invalid sticky limits", i)
		}
		switch p.Affinity {
		case "", "source-ip", "username", "destination", "source-ip-destination":
		default:
			return fmt.Errorf("pools[%d]: invalid affinity", i)
		}
		pools[p.Name] = p
	}
	for i, p := range c.Policies {
		if p.Name == "" || policies[p.Name] {
			return fmt.Errorf("policies[%d]: missing or duplicate name", i)
		}
		if p.Fallback != "" && p.Fallback != "block" && p.Fallback != "direct" {
			return fmt.Errorf("policies[%d]: invalid fallback or direct fallback with kill switch enabled", i)
		}
		if p.Fallback == "direct" && p.KillSwitch != nil && *p.KillSwitch {
			return fmt.Errorf("policies[%d]: invalid fallback or direct fallback with kill switch enabled", i)
		}
		if p.DefaultAction != "" && !validAction(p.DefaultAction) {
			return fmt.Errorf("policies[%d]: invalid default action", i)
		}
		for _, rule := range p.Rules {
			count := 0
			for _, value := range []string{rule.Domain, rule.DomainSuffix, rule.IP, rule.CIDR} {
				if value != "" {
					count++
				}
			}
			if !validAction(rule.Action) || count != 1 {
				return fmt.Errorf("policies[%d]: invalid rule", i)
			}
			if (rule.Domain != "" && (strings.TrimSpace(rule.Domain) != rule.Domain || strings.ContainsAny(rule.Domain, "/ :*"))) || (rule.DomainSuffix != "" && (strings.TrimSpace(rule.DomainSuffix) != rule.DomainSuffix || strings.ContainsAny(rule.DomainSuffix, "/ :*"))) || (rule.IP != "" && net.ParseIP(rule.IP) == nil) {
				return fmt.Errorf("policies[%d]: invalid rule", i)
			}
			if rule.CIDR != "" {
				if _, _, err := net.ParseCIDR(rule.CIDR); err != nil {
					return fmt.Errorf("policies[%d]: invalid rule", i)
				}
			}
		}
		policies[p.Name] = true
	}
	for i, l := range c.Listeners {
		p, ok := pools[l.Pool]
		if l.Name == "" || names[l.Name] || !ok || !policies[l.Policy] {
			return fmt.Errorf("listeners[%d]: missing or duplicate name, or unknown pool or policy reference", i)
		}
		names[l.Name] = true
		seenUsers := map[string]bool{}
		for _, user := range l.Users {
			if !l.Authentication || l.Type == "tun" || user.Username == "" || user.Password == "" || seenUsers[user.Username] {
				return invalid("listener users")
			}
			seenUsers[user.Username] = true
		}
		for _, source := range l.AllowedSources {
			if _, _, err := net.ParseCIDR(source); err != nil {
				return invalid("listener source")
			}
		}
		if l.Type == "tun" && len(l.AllowedSources) > 0 {
			return invalid("TUN source restrictions")
		}
		if l.Type != "tun" && (len(l.TUNAddress) > 0 || len(l.TUNRoutes) > 0) {
			return invalid("TUN settings")
		}
		for _, prefix := range append(append([]string{}, l.TUNAddress...), l.TUNRoutes...) {
			if _, _, err := net.ParseCIDR(prefix); err != nil {
				return invalid("TUN prefix")
			}
		}
		if l.Type != "http" && l.Type != "socks5" && l.Type != "tun" {
			return invalid("listener type")
		}
		if err := l.ValidateUDPRelay(); err != nil {
			return invalid("listener UDP relay")
		}
		if l.UDP && l.Type != "socks5" && l.Type != "tun" {
			return invalid("listener UDP: only SOCKS5 and TUN support UDP")
		}
		if p.Affinity == "username" && (!l.Authentication || l.Type == "tun") {
			return invalid("listener authentication: username affinity requires an authenticated proxy listener")
		}
		if l.Type != "tun" {
			host, port, err := net.SplitHostPort(l.Listen)
			n, e := strconv.Atoi(port)
			if err != nil || host == "" || e != nil || n < 1 || n > 65535 {
				return invalid("listener address")
			}
			ip := net.ParseIP(host)
			if ip == nil {
				return invalid("listener address")
			}
			for _, prior := range addresses {
				if n == prior.port && (ip.Equal(prior.ip) || ip.IsUnspecified() || prior.ip.IsUnspecified()) {
					return invalid("duplicate listener")
				}
			}
			addresses = append(addresses, endpoint{ip, n})
		} else {
			if l.Listen != "" || tunSeen {
				return invalid("TUN listener")
			}
			tunSeen = true
		}
	}
	if len(c.Listeners) == 0 {
		return invalid("listeners")
	}
	return nil
}

func validAction(action string) bool {
	return action == "direct" || action == "block" || action == "proxy"
}
