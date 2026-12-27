package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/d1ys3nk0/hurdly-core/app/core"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/sourcestate"
)

// version is set by release builds.
var version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "config":
			if err := runConfigInit(os.Args[2:], os.Stdout, os.Stderr); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			return
		case "watchdog":
			ctx, cancel := signalContext()
			code := runWatchdog(ctx, os.Args[2:], os.Stdout, os.Stderr)
			cancel()
			if code != 0 {
				os.Exit(code)
			}
			return
		case "live", "status", "pools", "servers", "events", "select", "resurvey", "diagnose", "reload":
			if err := control(os.Args[1:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		}
	}
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(version)
		return
	}
	if len(os.Args) == 3 && os.Args[1] == "check" {
		c, err := core.Load(os.Args[2])
		if err == nil {
			err = core.Validate(c)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("configuration valid")
		return
	}
	if len(os.Args) != 3 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: hurdly version | hurdly run CONFIG.json | hurdly check CONFIG.json | hurdly config init --udp")
		os.Exit(2)
	}
	if err := run(os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	ctx, stop := signalContext()
	defer stop()
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(data, &fields)
	var instance interface{ Close() error }
	var stopControl func()
	if _, portable := fields["listeners"]; portable {
		if statePath := os.Getenv("HURDLY_SOURCE_STATE_FILE"); statePath != "" {
			lock, err := sourcestate.LockGateway(statePath)
			if err != nil {
				return err
			}
			defer lock.Close()
		}
		var running interface {
			Close() error
			SourceFailures() int
		}
		if os.Getenv("HURDLY_CONTROL_TOKEN_FILE") != "" {
			c, loadErr := config.Load(path)
			if loadErr != nil {
				return loadErr
			}
			running, stopControl, err = startManaged(ctx, path, c)
		} else {
			var c *core.Config
			c, err = core.Load(path)
			if err == nil {
				running, err = core.Start(ctx, c)
			}
		}
		if err == nil {
			instance = running
			if running.SourceFailures() > 0 {
				fmt.Fprintln(os.Stderr, "warning: one or more sources unavailable")
			}
		}
	} else {
		instance, err = engine.Start(ctx, data)
	}
	if err != nil {
		return err
	}
	<-ctx.Done()
	if stopControl != nil {
		stopControl()
	}
	return instance.Close()
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
