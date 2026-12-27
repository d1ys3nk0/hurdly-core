package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
)

func runWatchdog(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("watchdog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg watchdog.Config
	var status, authFile, providersFile, metricsListen, metricsSocket, metricsTokenFile string
	var interval time.Duration
	var once bool
	fs.StringVar(&cfg.Proxy, "proxy", "", "HTTP proxy listener URL")
	fs.StringVar(&cfg.Target, "target", "", "HTTP(S) transfer target URL")
	fs.StringVar(&providersFile, "providers-file", "", "private JSON provider list")
	fs.StringVar(&metricsSocket, "metrics-socket", "", "Unix socket metrics path")
	fs.StringVar(&metricsListen, "metrics-listen", "", "loopback metrics address")
	fs.StringVar(&metricsTokenFile, "metrics-token-file", "", "private metrics bearer token file")
	fs.StringVar(&authFile, "proxy-auth-file", "", "private JSON proxy credentials file")
	fs.StringVar(&status, "status-file", "", "private shared status file")
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "transfer timeout")
	fs.DurationVar(&interval, "interval", time.Minute, "interval between completions")
	fs.Int64Var(&cfg.ExpectedBytes, "expected-bytes", 0, "expected response size (zero disables exact check)")
	fs.Int64Var(&cfg.MaxBody, "max-body", 1<<20, "maximum response bytes")
	fs.IntVar(&cfg.ExpectedStatus, "expected-status", 200, "expected HTTP status")
	fs.BoolVar(&once, "once", false, "run one transfer")
	if fs.Parse(args) != nil {
		return 2
	}
	if fs.NArg() != 0 || status == "" || interval <= 0 || interval > 24*time.Hour || (providersFile == "" && cfg.Validate() != nil) || (providersFile != "" && cfg.Target != "") || ((metricsListen == "" && metricsSocket == "") != (metricsTokenFile == "")) || (metricsListen != "" && metricsSocket != "") {
		fmt.Fprintln(stderr, "invalid watchdog configuration")
		return 2
	}
	if authFile != "" {
		f, err := os.Open(authFile)
		if err != nil {
			fmt.Fprintln(stderr, "invalid proxy credentials file")
			return 2
		}
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 4096 {
			f.Close()
			fmt.Fprintln(stderr, "invalid proxy credentials file")
			return 2
		}
		var credentials struct {
			Username string `json:"username"`
			Password string `json:"password"`
		}
		err = json.NewDecoder(io.LimitReader(f, 4096)).Decode(&credentials)
		f.Close()
		if err != nil || credentials.Username == "" || credentials.Password == "" {
			fmt.Fprintln(stderr, "invalid proxy credentials file")
			return 2
		}
		cfg.Username, cfg.Password = credentials.Username, credentials.Password
	}
	providers := []watchdog.Provider{{Name: "default", Target: cfg.Target, ExpectedStatus: cfg.ExpectedStatus, ExpectedBytes: cfg.ExpectedBytes}}
	if providersFile != "" {
		data, err := readWatchdogPrivateFile(providersFile, 65536)
		providers = nil
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		decodeErr := decoder.Decode(&providers)
		var trailing any
		trailingErr := decoder.Decode(&trailing)
		if err != nil || decodeErr != nil || trailingErr != io.EOF || len(providers) == 0 || len(providers) > 16 {
			fmt.Fprintln(stderr, "invalid providers file")
			return 2
		}
	}
	configs := make([]watchdog.Config, len(providers))
	names := make(map[string]bool)
	for i, provider := range providers {
		var err error
		configs[i], err = provider.Config(cfg)
		if err != nil || names[provider.Name] || (providersFile != "" && provider.ExpectedBytes <= 0) {
			fmt.Fprintln(stderr, "invalid providers file")
			return 2
		}
		names[provider.Name] = true
	}
	var metrics *watchdog.Metrics
	if metricsListen != "" || metricsSocket != "" {
		token, tokenErr := readWatchdogPrivateFile(metricsTokenFile, 4096)
		value := strings.TrimSpace(string(token))
		if tokenErr != nil || len(value) < 32 || strings.ContainsAny(value, "\r\n") {
			fmt.Fprintln(stderr, "invalid metrics configuration")
			return 2
		}
		listener, cleanup, err := watchdogMetricsListener(metricsListen, metricsSocket)
		if err != nil {
			fmt.Fprintln(stderr, "metrics listener unavailable")
			return 1
		}
		defer cleanup()
		metrics = watchdog.NewMetrics(value)
		server := &http.Server{Handler: metrics, ReadHeaderTimeout: 5 * time.Second}
		defer server.Close()
		go func() { _ = server.Serve(listener) }()
	}
	encoder := json.NewEncoder(stdout)
	for {
		if ctx.Err() != nil {
			return 0
		}
		type outcome struct {
			snapshot watchdog.Snapshot
			duration time.Duration
		}
		results := make([]outcome, len(configs))
		done := make(chan int, len(configs))
		for i := range configs {
			go func(i int) {
				started := time.Now()
				results[i] = outcome{snapshot: watchdog.Probe(ctx, configs[i]), duration: time.Since(started)}
				done <- i
			}(i)
		}
		for range configs {
			<-done
		}
		snapshot := results[0].snapshot
		for i, result := range results {
			if metrics != nil {
				metrics.Record(providers[i].Name, result.snapshot, result.duration)
			}
			if result.snapshot.Result == watchdog.Success {
				snapshot = result.snapshot
			}
		}
		if ctx.Err() != nil {
			return 0
		}
		if err := watchdog.WriteStatus(status, snapshot); err != nil {
			fmt.Fprintln(stderr, "watchdog status write failed")
			return 1
		}
		if err := encoder.Encode(snapshot); err != nil {
			return 1
		}
		if once {
			if snapshot.Result != watchdog.Success {
				return 1
			}
			return 0
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return 0
		case <-timer.C:
		}
	}
}

// readWatchdogPrivateFile bounds reads and rejects links and group/world access.
func readWatchdogPrivateFile(path string, limit int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > limit {
		return nil, fmt.Errorf("invalid private file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, fmt.Errorf("invalid private file")
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, fmt.Errorf("invalid private file")
	}
	return data, nil
}

// watchdogMetricsListener never replaces an existing Unix path. The directory
// must prevent other users from replacing the socket between bind and cleanup.
func watchdogMetricsListener(address, socket string) (net.Listener, func(), error) {
	if socket == "" {
		host, _, err := net.SplitHostPort(address)
		ip := net.ParseIP(host)
		if err != nil || ip == nil || !ip.IsLoopback() {
			return nil, nil, fmt.Errorf("invalid loopback address")
		}
		l, err := net.Listen("tcp", address)
		if err != nil {
			return nil, nil, err
		}
		return l, func() { _ = l.Close() }, nil
	}
	dir, err := os.Stat(filepath.Dir(socket))
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&0022 != 0 {
		return nil, nil, fmt.Errorf("unsafe socket directory")
	}
	if _, err := os.Lstat(socket); !os.IsNotExist(err) {
		return nil, nil, fmt.Errorf("socket path already exists")
	}
	l, err := net.Listen("unix", socket)
	if err != nil {
		return nil, nil, err
	}
	unix, ok := l.(*net.UnixListener)
	if !ok {
		_ = l.Close()
		return nil, nil, fmt.Errorf("unexpected listener")
	}
	unix.SetUnlinkOnClose(false)
	info, err := os.Lstat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		_ = l.Close()
		return nil, nil, fmt.Errorf("invalid socket")
	}
	if err = os.Chmod(socket, 0600); err != nil {
		_ = l.Close()
		_ = os.Remove(socket)
		return nil, nil, err
	}
	return l, func() {
		_ = l.Close()
		current, err := os.Lstat(socket)
		if err == nil && os.SameFile(info, current) {
			_ = os.Remove(socket)
		}
	}, nil
}
