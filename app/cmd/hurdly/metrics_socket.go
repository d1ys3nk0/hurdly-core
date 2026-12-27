package main

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const metricsSocketRecordPrefix = "hurdly-metrics-v1 "

func watchdogMetricsListener(address, socket string) (net.Listener, func(), error) {
	if socket == "" {
		host, _, err := net.SplitHostPort(address)
		ip := net.ParseIP(host)
		if err != nil || ip == nil || !ip.IsLoopback() {
			return nil, nil, errors.New("invalid loopback address")
		}
		l, err := net.Listen("tcp", address)
		if err != nil {
			return nil, nil, err
		}
		return l, func() { _ = l.Close() }, nil
	}

	dir, err := os.Stat(filepath.Dir(socket))
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&0022 != 0 {
		return nil, nil, errors.New("unsafe socket directory")
	}
	lock, err := lockMetricsSocket(socket + ".lock")
	if err != nil {
		return nil, nil, err
	}
	release := func() {
		if lock != nil {
			_ = lock.Close()
		}
	}
	var record string
	if lock != nil {
		data, err := io.ReadAll(io.LimitReader(lock, 129))
		if err != nil || len(data) > 128 || (len(data) > 0 && !strings.HasPrefix(string(data), metricsSocketRecordPrefix)) {
			release()
			return nil, nil, errors.New("invalid metrics socket lock record")
		}
		record = string(data)
	}
	if err := recoverMetricsSocket(socket, record); err != nil {
		release()
		return nil, nil, err
	}

	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		release()
		return nil, nil, err
	}
	l.SetUnlinkOnClose(false)
	info, err := os.Lstat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		_ = l.Close()
		release()
		return nil, nil, errors.New("invalid metrics socket")
	}

	// A private directory protects the path from other users. The lock remains
	// held through close and unlink, keeping cooperating starters serialized.
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = l.Close()
			if current, err := os.Lstat(socket); err == nil && os.SameFile(info, current) {
				if os.Remove(socket) == nil && lock != nil {
					_ = lock.Truncate(0)
				}
			}
			release()
		})
	}
	if err := os.Chmod(socket, 0600); err != nil {
		cleanup()
		return nil, nil, err
	}
	if lock != nil {
		if err := recordMetricsSocket(lock, metricsSocketIdentity(info)); err != nil {
			cleanup()
			return nil, nil, err
		}
	}
	return l, cleanup, nil
}

func recoverMetricsSocket(socket, record string) error {
	info, err := os.Lstat(socket)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil || info.Mode()&os.ModeSocket == 0 || record == "" || metricsSocketIdentity(info) != record {
		return errors.New("socket path already exists")
	}
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err == nil {
		_ = conn.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return errors.New("socket path may still be in use")
	}
	current, err := os.Lstat(socket)
	if err != nil || current.Mode()&os.ModeSocket == 0 || metricsSocketIdentity(current) != record {
		return errors.New("metrics socket changed during recovery")
	}
	return os.Remove(socket)
}

func recordMetricsSocket(lock *os.File, identity string) error {
	// Keep this file in place: replacing it would give another process an
	// unlocked inode while the first process still owns the original lock.
	if err := lock.Truncate(0); err != nil {
		return err
	}
	if _, err := lock.WriteAt([]byte(identity), 0); err != nil {
		return err
	}
	return lock.Sync()
}
