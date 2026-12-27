//go:build darwin || linux

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func lockMetricsSocket(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_CREAT|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, errors.New("cannot open metrics socket lock")
	}
	lock := os.NewFile(uintptr(fd), path)
	info, err := lock.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		_ = lock.Close()
		return nil, errors.New("unsafe metrics socket lock")
	}
	stat := info.Sys().(*syscall.Stat_t)
	if stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		_ = lock.Close()
		return nil, errors.New("unsafe metrics socket lock ownership")
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, errors.New("cannot acquire metrics socket lock")
	}
	current, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, current) {
		_ = lock.Close()
		return nil, errors.New("metrics socket lock changed")
	}
	return lock, nil
}

func metricsSocketIdentity(info os.FileInfo) string {
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%s%d %d %d\n", metricsSocketRecordPrefix, stat.Dev, stat.Ino, info.ModTime().UnixNano())
}
