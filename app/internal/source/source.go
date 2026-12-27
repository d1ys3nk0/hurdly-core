// Package source imports proxy candidates without activating them.
package source

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Input contains either a subscription URL or inline data. Names identify membership.
type Input struct {
	Name, URL   string
	Data        []byte
	SkipInvalid bool `json:",omitempty"`
}
type Membership struct{ Source, Label string }

// Candidate's options contain credentials and must be treated as secret.
type Candidate struct {
	ID         string
	Options    json.RawMessage
	Membership []Membership
}

// Report contains bounded aggregate counts and never contains source data.
type Report struct{ Malformed, Unsupported int }
type Options struct {
	Roots  *x509.CertPool
	Report func(Report)
}

const maxBytes = 1 << 20

var invalid = errors.New("malformed source")
var unsupported = errors.New("unsupported source option")

type ErrorCategory string

const (
	ErrorFetch       ErrorCategory = "fetch"
	ErrorMalformed   ErrorCategory = "malformed"
	ErrorUnsupported ErrorCategory = "unsupported"
)

// ImportError identifies a failed input without exposing its contents.
type ImportError struct {
	Index    int
	Category ErrorCategory
}

func (e *ImportError) Error() string { return fmt.Sprintf("source[%d]: %s", e.Index, e.Category) }

// Import returns no candidates on any fetch or parse failure.
func Import(ctx context.Context, inputs []Input, opts Options) ([]Candidate, error) {
	if len(inputs) > 128 {
		return nil, invalid
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	data := make([][]byte, len(inputs))
	errs := make([]error, len(inputs))
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	names := map[string]bool{}
	for _, in := range inputs {
		if in.Name == "" || names[in.Name] || (in.URL == "") == (in.Data == nil) {
			return nil, invalid
		}
		names[in.Name] = true
	}
	for i, in := range inputs {
		wg.Add(1)
		go func(i int, in Input) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[i] = invalid
				return
			}
			if in.URL != "" {
				data[i], errs[i] = fetch(ctx, in.URL, opts.Roots)
			} else {
				data[i] = in.Data
				if len(in.Data) > maxBytes {
					errs[i] = invalid
				}
			}
		}(i, in)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, invalid
	}
	result := []Candidate{}
	report := Report{}
	defer func() {
		if opts.Report != nil {
			opts.Report(report)
		}
	}()
	indexes := map[string]int{}
	for i, in := range inputs {
		if errs[i] != nil {
			return nil, &ImportError{Index: i, Category: ErrorFetch}
		}
		nodes, skipped, err := parseInput(data[i], in.SkipInvalid)
		report.Malformed += skipped.Malformed
		report.Unsupported += skipped.Unsupported
		if err != nil {
			category := ErrorMalformed
			if errors.Is(err, unsupported) {
				category = ErrorUnsupported
			}
			return nil, &ImportError{Index: i, Category: category}
		}
		for _, n := range nodes {
			b, err := json.Marshal(n.options)
			if err != nil {
				return nil, invalid
			}
			hash := sha256.Sum256(b)
			id := hex.EncodeToString(hash[:])
			membership := Membership{Source: in.Name, Label: n.label}
			if j, ok := indexes[id]; ok {
				result[j].Membership = append(result[j].Membership, membership)
			} else {
				indexes[id] = len(result)
				result = append(result, Candidate{ID: id, Options: b, Membership: []Membership{membership}})
			}
		}
	}
	return result, nil
}
func fetch(ctx context.Context, raw string, roots *x509.CertPool) ([]byte, error) {
	u, e := url.Parse(raw)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return nil, invalid
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	defer transport.CloseIdleConnections()
	c := http.Client{Transport: transport}
	c.Timeout = 30 * time.Second
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 || req.URL.Scheme != "https" || !strings.EqualFold(req.URL.Host, u.Host) || req.URL.User != nil {
			return invalid
		}
		return nil
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if e != nil {
		return nil, invalid
	}
	req.Header.Set("Accept-Encoding", "identity")
	res, e := c.Do(req)
	if e != nil {
		return nil, invalid
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || (res.Header.Get("Content-Encoding") != "" && res.Header.Get("Content-Encoding") != "identity") {
		return nil, invalid
	}
	b, e := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if e != nil || len(b) > maxBytes {
		return nil, invalid
	}
	return b, nil
}

type node struct {
	options map[string]any
	label   string
}

func parseInput(data []byte, tolerant bool) ([]node, Report, error) {
	s := strings.TrimSpace(string(data))
	if s != "" && !strings.Contains(s, "://") && !strings.HasPrefix(s, "{") {
		var b []byte
		var err error
		for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
			b, err = enc.DecodeString(s)
			if err == nil {
				break
			}
		}
		if err != nil || len(b) > maxBytes {
			return nil, Report{}, invalid
		}
		s = strings.TrimSpace(string(b))
	}
	if !tolerant {
		nodes, err := parse([]byte(s))
		return nodes, Report{}, err
	}
	var nodes []node
	var report Report
	record := func(err error) {
		if errors.Is(err, unsupported) {
			report.Unsupported++
		} else {
			report.Malformed++
		}
	}
	if strings.HasPrefix(s, "{") {
		d := json.NewDecoder(strings.NewReader(s))
		if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
			return nil, report, invalid
		}
		var outbounds []json.RawMessage
		seen := false
		for d.More() {
			key, err := d.Token()
			name, ok := key.(string)
			if err != nil || !ok || !strings.EqualFold(name, "outbounds") || seen {
				return nil, report, invalid
			}
			seen = true
			if d.Decode(&outbounds) != nil {
				return nil, report, invalid
			}
		}
		if tok, err := d.Token(); err != nil || tok != json.Delim('}') {
			return nil, report, invalid
		}
		if _, err := d.Token(); err != io.EOF {
			return nil, report, invalid
		}
		if len(outbounds) == 0 || len(outbounds) > 4096 {
			return nil, report, invalid
		}
		for _, raw := range outbounds {
			check := json.NewDecoder(bytes.NewReader(raw))
			if uniqueJSON(check, 0) != nil {
				record(invalid)
				continue
			}
			if _, err := check.Token(); err != io.EOF {
				record(invalid)
				continue
			}
			var n jsonNode
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&n); err != nil {
				if strings.HasPrefix(err.Error(), "json: unknown field ") {
					record(unsupported)
				} else {
					record(invalid)
				}
				continue
			}
			m, err := normalize(n)
			if err != nil {
				record(err)
				continue
			}
			nodes = append(nodes, node{options: m, label: n.Tag})
		}
	} else {
		lines := strings.Split(s, "\n")
		if len(lines) > 4096 {
			return nil, report, invalid
		}
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			n, err := link(line)
			if err != nil {
				record(err)
				continue
			}
			nodes = append(nodes, n)
		}
	}
	if len(nodes) == 0 {
		return nil, report, invalid
	}
	return nodes, report, nil
}

func parse(data []byte) ([]node, error) {
	s := strings.TrimSpace(string(data))
	if s == "" {
		return nil, invalid
	}
	if !strings.Contains(s, "://") && !strings.HasPrefix(s, "{") {
		var b []byte
		var e error
		for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
			b, e = enc.DecodeString(s)
			if e == nil {
				break
			}
		}
		if e != nil || len(b) > maxBytes {
			return nil, invalid
		}
		s = strings.TrimSpace(string(b))
	}
	if strings.HasPrefix(s, "{") {
		return parseJSON([]byte(s))
	}
	lines := strings.Split(s, "\n")
	if len(lines) > 4096 {
		return nil, invalid
	}
	nodes := make([]node, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		n, e := link(line)
		if e != nil {
			return nil, e
		}
		nodes = append(nodes, n)
	}
	if len(nodes) == 0 {
		return nil, invalid
	}
	return nodes, nil
}
func link(s string) (node, error) {
	u, e := url.Parse(s)
	if e != nil || u.Hostname() == "" || u.Port() == "" || (u.Path != "" && u.Path != "/") {
		return node{}, invalid
	}
	port, e := strconv.Atoi(u.Port())
	if e != nil {
		return node{}, invalid
	}
	kind := strings.ToLower(u.Scheme)
	if kind == "socks5" {
		kind = "socks"
	}
	if kind == "hy2" {
		kind = "hysteria2"
	}
	n := jsonNode{Type: kind, Server: u.Hostname(), Port: port, Tag: u.Fragment}
	q, e := url.ParseQuery(u.RawQuery)
	if e != nil {
		return node{}, invalid
	}
	for _, v := range q {
		if len(v) != 1 {
			return node{}, invalid
		}
	}
	switch kind {
	case "socks", "http":
		if len(q) != 0 {
			return node{}, unsupported
		}
		if u.User != nil {
			n.Username = u.User.Username()
			n.Password, _ = u.User.Password()
		}
	case "vless":
		if u.User == nil {
			return node{}, invalid
		}
		if _, ok := u.User.Password(); ok {
			return node{}, invalid
		}
		n.UUID = u.User.Username()
		for k := range q {
			switch k {
			case "security", "sni", "fp", "pbk", "sid", "flow", "encryption", "type":
			default:
				return node{}, unsupported
			}
		}
		if v := q.Get("encryption"); v != "" && v != "none" {
			return node{}, unsupported
		}
		if v := q.Get("type"); v != "" && v != "tcp" {
			return node{}, unsupported
		}
		n.Flow = q.Get("flow")
		switch q.Get("security") {
		case "", "none":
			if q.Get("sni") != "" || q.Get("fp") != "" || q.Get("pbk") != "" || q.Get("sid") != "" || n.Flow != "" {
				return node{}, invalid
			}
		case "tls":
			if q.Get("pbk") != "" || q.Get("sid") != "" {
				return node{}, invalid
			}
			n.TLS = &jsonTLS{Enabled: true, ServerName: q.Get("sni")}
			if q.Get("fp") != "" {
				n.TLS.UTLS = &jsonUTLS{Enabled: true, Fingerprint: q.Get("fp")}
			}
		case "reality":
			n.TLS = &jsonTLS{Enabled: true, ServerName: q.Get("sni"), UTLS: &jsonUTLS{Enabled: true, Fingerprint: q.Get("fp")}, Reality: &jsonReality{Enabled: true, PublicKey: q.Get("pbk"), ShortID: q.Get("sid")}}
		default:
			return node{}, invalid
		}
	case "hysteria2":
		if u.User == nil {
			return node{}, invalid
		}
		if _, ok := u.User.Password(); ok {
			return node{}, invalid
		}
		n.Password = u.User.Username()
		for k := range q {
			switch k {
			case "sni", "insecure":
			default:
				return node{}, unsupported
			}
		}
		n.TLS = &jsonTLS{Enabled: true, ServerName: q.Get("sni")}
		switch q.Get("insecure") {
		case "", "0":
		case "1":
			n.TLS.Insecure = true
		default:
			return node{}, invalid
		}
	default:
		return node{}, unsupported
	}
	m, e := normalize(n)
	if e != nil {
		return node{}, invalid
	}
	return node{options: m, label: n.Tag}, nil
}

// jsonNode is an intentionally narrow, strictly decoded subset of sing-box's
// outbound schema. Unknown options, including detours and file paths, fail closed.
type jsonNode struct {
	Type     string   `json:"type"`
	Tag      string   `json:"tag,omitempty"`
	Server   string   `json:"server"`
	Port     int      `json:"server_port"`
	Username string   `json:"username,omitempty"`
	Password string   `json:"password,omitempty"`
	UUID     string   `json:"uuid,omitempty"`
	Flow     string   `json:"flow,omitempty"`
	TLS      *jsonTLS `json:"tls,omitempty"`
}
type jsonTLS struct {
	Enabled    bool         `json:"enabled"`
	ServerName string       `json:"server_name,omitempty"`
	Insecure   bool         `json:"insecure,omitempty"`
	ALPN       []string     `json:"alpn,omitempty"`
	UTLS       *jsonUTLS    `json:"utls,omitempty"`
	Reality    *jsonReality `json:"reality,omitempty"`
}
type jsonUTLS struct {
	Enabled     bool   `json:"enabled"`
	Fingerprint string `json:"fingerprint,omitempty"`
}
type jsonReality struct {
	Enabled   bool   `json:"enabled"`
	PublicKey string `json:"public_key,omitempty"`
	ShortID   string `json:"short_id,omitempty"`
}

var uuidPattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func uniqueJSON(d *json.Decoder, depth int) error {
	if depth > 32 {
		return invalid
	}
	t, e := d.Token()
	if e != nil {
		return invalid
	}
	x, ok := t.(json.Delim)
	if !ok {
		return nil
	}
	switch x {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return invalid
			}
			key, ok := k.(string)
			if !ok {
				return invalid
			}
			key = strings.ToLower(key)
			if seen[key] {
				return invalid
			}
			seen[key] = true
			if uniqueJSON(d, depth+1) != nil {
				return invalid
			}
		}
		_, e = d.Token()
		return e
	case '[':
		for d.More() {
			if uniqueJSON(d, depth+1) != nil {
				return invalid
			}
		}
		_, e = d.Token()
		return e
	}
	return invalid
}
func parseJSON(data []byte) ([]node, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	if uniqueJSON(d, 0) != nil {
		return nil, invalid
	}
	if _, e := d.Token(); e != io.EOF {
		return nil, invalid
	}
	var envelope struct {
		Outbounds []jsonNode `json:"outbounds"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if e := dec.Decode(&envelope); e != nil {
		if strings.HasPrefix(e.Error(), "json: unknown field ") {
			return nil, unsupported
		}
		return nil, invalid
	}
	if len(envelope.Outbounds) == 0 || len(envelope.Outbounds) > 4096 {
		return nil, invalid
	}
	out := make([]node, 0, len(envelope.Outbounds))
	for _, n := range envelope.Outbounds {
		m, e := normalize(n)
		if e != nil {
			return nil, e
		}
		out = append(out, node{options: m, label: n.Tag})
	}
	return out, nil
}
func normalize(n jsonNode) (map[string]any, error) {
	if n.Server == "" || n.Port < 1 || n.Port > 65535 || strings.ContainsAny(n.Server, " /\\@") {
		return nil, invalid
	}
	m := map[string]any{"type": n.Type, "server": strings.ToLower(n.Server), "server_port": n.Port}
	switch n.Type {
	case "socks", "http":
		if n.UUID != "" || n.Flow != "" || (n.Type == "socks" && n.TLS != nil) {
			return nil, invalid
		}
		if n.Username != "" {
			m["username"] = n.Username
		}
		if n.Password != "" {
			m["password"] = n.Password
		}
	case "vless":
		if !uuidPattern.MatchString(n.UUID) || n.Username != "" || n.Password != "" || (n.Flow != "" && (n.Flow != "xtls-rprx-vision" || n.TLS == nil)) {
			return nil, invalid
		}
		m["uuid"] = strings.ToLower(n.UUID)
		if n.Flow != "" {
			m["flow"] = n.Flow
		}
	case "hysteria2":
		if n.Password == "" || n.Username != "" || n.UUID != "" || n.Flow != "" || n.TLS == nil {
			return nil, invalid
		}
		m["password"] = n.Password
	default:
		return nil, unsupported
	}
	if n.TLS != nil {
		t := n.TLS
		if !t.Enabled {
			return nil, invalid
		}
		tm := map[string]any{"enabled": true}
		if t.ServerName != "" && !strings.EqualFold(t.ServerName, n.Server) {
			tm["server_name"] = t.ServerName
		}
		if t.Insecure {
			tm["insecure"] = true
		}
		if len(t.ALPN) > 0 {
			for _, v := range t.ALPN {
				if v == "" {
					return nil, invalid
				}
			}
			tm["alpn"] = t.ALPN
		}
		if t.UTLS != nil {
			if !t.UTLS.Enabled || !validFingerprint(t.UTLS.Fingerprint) {
				return nil, invalid
			}
			tm["utls"] = map[string]any{"enabled": true, "fingerprint": t.UTLS.Fingerprint}
		}
		if t.Reality != nil {
			r := t.Reality
			key, e := base64.RawURLEncoding.DecodeString(r.PublicKey)
			if !r.Enabled || e != nil || len(key) != 32 || len(r.ShortID) > 16 || len(r.ShortID)%2 != 0 || t.UTLS == nil || n.Type != "vless" || t.Insecure {
				return nil, invalid
			}
			if _, e = hex.DecodeString(r.ShortID); e != nil {
				return nil, invalid
			}
			rm := map[string]any{"enabled": true, "public_key": r.PublicKey}
			if r.ShortID != "" {
				rm["short_id"] = strings.ToLower(r.ShortID)
			}
			tm["reality"] = rm
		}
		m["tls"] = tm
	}
	return m, nil
}

func validFingerprint(v string) bool {
	switch v {
	case "chrome_psk", "chrome_psk_shuffle", "chrome_padding_psk_shuffle", "chrome_pq", "chrome_pq_psk", "chrome", "firefox", "edge", "safari", "360", "qq", "ios", "android", "random", "randomized":
		return true
	}
	return false
}
