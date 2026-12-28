package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/secretinput"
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
		if err := checkConfiguration(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("configuration valid")
		return
	}
	if len(os.Args) != 3 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: hurdly version | hurdly run (CONFIG.json | --config-env) | hurdly check (CONFIG.json | --config-env) | hurdly config init --udp")
		os.Exit(2)
	}
	if err := run(os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

const configEnvFlag = "--config-env"

func loadEnvironmentConfig() (*config.Config, error) {
	data, err := secretinput.DecodeBase64(os.Getenv("HURDLY_CONFIG_BASE64"), config.MaxSize)
	if err != nil {
		return nil, errors.New("HURDLY_CONFIG_BASE64 must contain a Base64-encoded portable configuration")
	}
	return config.Parse(data, ".")
}

func checkConfiguration(input string) error {
	load := func() (*config.Config, error) { return config.Load(input) }
	if input == configEnvFlag {
		load = loadEnvironmentConfig
	}
	cfg, err := load()
	if err != nil {
		return err
	}
	return engine.ValidatePortable(cfg)
}

func run(input string) error {
	ctx, stop := signalContext()
	defer stop()
	if input == configEnvFlag {
		cfg, err := loadEnvironmentConfig()
		if err != nil {
			return err
		}
		return runPortable(ctx, cfg, "")
	}

	path := input
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(data, &fields)
	if _, portable := fields["listeners"]; portable {
		cfg, err := config.Load(path)
		if err != nil {
			return err
		}
		return runPortable(ctx, cfg, path)
	}
	instance, err := engine.Start(ctx, data)
	if err != nil {
		return err
	}
	<-ctx.Done()
	return instance.Close()
}

func runPortable(ctx context.Context, cfg *config.Config, path string) error {
	if statePath := os.Getenv("HURDLY_SOURCE_STATE_FILE"); statePath != "" {
		lock, err := sourcestate.LockGateway(statePath)
		if err != nil {
			return err
		}
		defer lock.Close()
	}

	var runtime *engine.PortableRuntime
	var stopControl func()
	var err error
	if tokenConfigured("CONTROL") || tokenConfigured("EVENTS") || tokenConfigured("METRICS") {
		runtime, stopControl, err = startManaged(ctx, path, cfg)
	} else {
		runtime, err = engine.StartPortableRuntime(ctx, cfg, engine.PortableOptions{})
	}
	if err != nil {
		return err
	}
	if runtime.SourceFailures() > 0 {
		fmt.Fprintln(os.Stderr, "warning: one or more sources unavailable")
	}
	<-ctx.Done()
	if stopControl != nil {
		stopControl()
	}
	return runtime.Close()
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
