//go:build darwin || linux

package management_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
)

func TestHookCancellationStopsChild(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "hook")
	marker := filepath.Join(dir, "child-ran")
	started := filepath.Join(dir, "child-started")
	content := "#!/bin/sh\n(/bin/echo yes > " + started + "; /bin/sleep 3; /bin/echo bad > " + marker + ") &\nwait\n"
	if err := os.WriteFile(script, []byte(content), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- (management.Hook{Executable: script, Timeout: 15 * time.Second}).Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("hook exited before child started: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("child did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected cancellation")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation was not bounded")
	}
	time.Sleep(3500 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("child survived: %v", err)
	}
}
