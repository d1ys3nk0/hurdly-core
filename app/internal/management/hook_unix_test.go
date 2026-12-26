//go:build darwin || linux

package management_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/management"
)

func TestHookCancellationStopsChild(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "hook")
	marker := filepath.Join(dir, "child-ran")
	started := filepath.Join(dir, "child-started")
	content := "#!/bin/sh\n(/bin/echo yes > " + started + "; /bin/sleep 2; /bin/echo bad > " + marker + ") &\nwait\n"
	if err := os.WriteFile(script, []byte(content), 0700); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := (management.Hook{Executable: script, Timeout: time.Second}).Run(context.Background())
	if err == nil {
		t.Fatal("expected timeout")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("cancellation was not bounded")
	}
	if _, err := os.Stat(started); err != nil {
		t.Fatal("child did not start", err)
	}
	time.Sleep(1500 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("child survived: %v", err)
	}
}
