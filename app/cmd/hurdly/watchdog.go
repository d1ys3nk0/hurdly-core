package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
)

func runWatchdog(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("watchdog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg watchdog.Config
	var status, authFile string
	var interval time.Duration
	var once bool
	fs.StringVar(&cfg.Proxy, "proxy", "", "HTTP proxy listener URL")
	fs.StringVar(&cfg.Target, "target", "", "HTTP(S) transfer target URL")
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
	if fs.NArg() != 0 || status == "" || interval <= 0 || interval > 24*time.Hour || cfg.Validate() != nil {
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
	encoder := json.NewEncoder(stdout)
	for {
		if ctx.Err() != nil {
			return 0
		}
		snapshot := watchdog.Probe(ctx, cfg)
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
