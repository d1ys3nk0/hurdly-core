//go:build darwin || linux

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestMetricsSocketRecoversAfterProcessDeath(t *testing.T) {
	const childSocketEnv = "HURDLY_TEST_METRICS_CHILD_SOCKET"
	if socket := os.Getenv(childSocketEnv); socket != "" {
		listener, cleanup, err := watchdogMetricsListener("", socket)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		fmt.Fprint(os.Stdout, "ready\n")
		for {
			conn, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
		}
	}

	// Keep the synthetic path within the Unix socket address length limit.
	dir, err := os.MkdirTemp("/tmp", "hurdly-metrics-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "metrics.sock")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, executable, "-test.run=^TestMetricsSocketRecoversAfterProcessDeath$")
	child.Env = append(os.Environ(), childSocketEnv+"="+socket)
	child.Stderr = os.Stderr
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	})
	var ready [6]byte
	if _, err := io.ReadFull(stdout, ready[:]); err != nil || string(ready[:]) != "ready\n" {
		t.Fatalf("fixture did not start: %q, %v", ready, err)
	}

	if _, cleanup, err := watchdogMetricsListener("", socket); err == nil {
		cleanup()
		t.Fatal("replaced a live metrics socket")
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("fixture exited normally")
	}
	stale, err := os.Lstat(socket)
	if err != nil || stale.Mode()&os.ModeSocket == 0 {
		t.Fatalf("fixture left no stale socket: %v, %v", stale, err)
	}

	_, cleanup, err := watchdogMetricsListener("", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	info, err := os.Lstat(socket)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("recovered socket has incorrect permissions: %v, %v", info, err)
	}
	cleanup()
	if _, err := os.Lstat(socket); !os.IsNotExist(err) {
		t.Fatalf("socket remains after clean shutdown: %v", err)
	}
}

func TestMetricsSocketPreservesUnrelatedStaleSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "hurdly-metrics-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "metrics.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	listener.Close()
	before, err := os.Lstat(socket)
	if err != nil {
		t.Fatal(err)
	}
	if _, cleanup, err := watchdogMetricsListener("", socket); err == nil {
		cleanup()
		t.Fatal("replaced an unrelated stale socket")
	}
	after, err := os.Lstat(socket)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("unrelated socket was changed: %v, %v", after, err)
	}
}
