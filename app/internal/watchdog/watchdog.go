// Package watchdog measures a client transfer independently of gateway health.
package watchdog

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

type Result string

const (
	Success  Result = "success"
	Timeout  Result = "timeout"
	Rejected Result = "rejected"
	Failed   Result = "failed"
)

type State string

const (
	Fresh  State = "fresh"
	Stale  State = "stale"
	Absent State = "absent"
)

type Snapshot struct {
	CompletedAt time.Time `json:"completed_at"`
	Result      Result    `json:"result"`
	StatusCode  int       `json:"status_code,omitempty"`
}
type Config struct {
	Proxy, Target      string
	Username, Password string
	Timeout            time.Duration
	MaxBody            int64
	ExpectedBytes      int64
	ExpectedStatus     int
}

func (c Config) Validate() error {
	p, err := url.Parse(c.Proxy)
	if err != nil || p == nil || p.Scheme != "http" || p.Host == "" || p.User != nil || p.Path != "" || p.RawQuery != "" || p.Fragment != "" {
		return errors.New("proxy must be an HTTP proxy URL without credentials or path")
	}
	u, err := url.Parse(c.Target)
	if err != nil || u == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
		return errors.New("target must be an HTTP(S) URL without credentials or fragment")
	}
	if c.Timeout <= 0 || c.Timeout > 5*time.Minute || c.MaxBody <= 0 || c.MaxBody > 16<<20 || c.ExpectedBytes < 0 || c.ExpectedBytes > c.MaxBody || c.ExpectedStatus < 100 || c.ExpectedStatus > 599 {
		return errors.New("invalid timeout, body limit or expected status")
	}
	return nil
}

func Probe(ctx context.Context, c Config) (s Snapshot) {
	defer func() { s.CompletedAt = time.Now().UTC() }()
	s.Result = Failed
	if c.Validate() != nil {
		return
	}
	p, _ := url.Parse(c.Proxy)
	if c.Username != "" {
		p.User = url.UserPassword(c.Username, c.Password)
	}
	transport := &http.Transport{Proxy: http.ProxyURL(p), DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: c.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Target, nil)
	if err != nil {
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		if isTimeout(err) {
			s.Result = Timeout
		}
		return
	}
	defer resp.Body.Close()
	s.StatusCode = resp.StatusCode
	if resp.StatusCode != c.ExpectedStatus {
		s.Result = Rejected
		return
	}
	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, c.MaxBody+1))
	if err != nil {
		if isTimeout(err) {
			s.Result = Timeout
		}
		return
	}
	if n == 0 || n > c.MaxBody || (c.ExpectedBytes > 0 && n != c.ExpectedBytes) {
		return
	}
	s.Result = Success
	return
}
func isTimeout(err error) bool {
	var n net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &n) && n.Timeout())
}

func WriteStatus(path string, s Snapshot) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".watchdog-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(name, path)
}
func ReadStatus(path string, now time.Time, maxAge time.Duration) (Snapshot, State) {
	var s Snapshot
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 4096 {
		return s, Absent
	}
	f, err := os.Open(path)
	if err != nil {
		return s, Absent
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || opened.Mode().Perm()&0077 != 0 || !os.SameFile(info, opened) {
		return s, Absent
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 {
		return s, Absent
	}
	if err = json.Unmarshal(data, &s); err != nil || s.CompletedAt.IsZero() || maxAge <= 0 || (s.Result != Success && s.Result != Timeout && s.Result != Rejected && s.Result != Failed) {
		return Snapshot{}, Absent
	}
	age := now.Sub(s.CompletedAt)
	if age < 0 || age > maxAge {
		return s, Stale
	}
	return s, Fresh
}

// Age returns the time since completion, clamped to zero for future timestamps.
func (s Snapshot) Age(now time.Time) time.Duration {
	d := now.Sub(s.CompletedAt)
	if d < 0 {
		return 0
	}
	return d
}
