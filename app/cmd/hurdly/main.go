package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/engine"
)

// version is set by release builds.
var version = "dev"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(version)
		return
	}
	if len(os.Args) == 3 && os.Args[1] == "check" {
		c, err := config.Load(os.Args[2])
		if err == nil {
			err = engine.ValidatePortable(c)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("configuration valid")
		return
	}
	if len(os.Args) != 3 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: hurdly version | hurdly run CONFIG.json | hurdly check CONFIG.json")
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(data, &fields)
	var instance interface{ Close() error }
	if _, portable := fields["listeners"]; portable {
		c, loadErr := config.Load(path)
		if loadErr != nil {
			return loadErr
		}
		var portable *engine.PortableRuntime
		portable, err = engine.StartPortableRuntime(ctx, c, engine.PortableOptions{})
		if err == nil {
			if portable.SourceFailures() > 0 {
				fmt.Fprintln(os.Stderr, "warning: one or more sources unavailable")
			}
			instance = portable
		}
	} else {
		instance, err = engine.Start(ctx, data)
	}
	if err != nil {
		return err
	}
	<-ctx.Done()
	return instance.Close()
}
