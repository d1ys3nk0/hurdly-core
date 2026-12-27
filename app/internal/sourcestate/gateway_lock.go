package sourcestate

import (
	"errors"
	"os"
	"path/filepath"
)

// LockGateway reserves a source state path for the lifetime of a CLI gateway.
// The manager's separate transaction lock remains available during refreshes.
func LockGateway(path string) (*os.File, error) {
	dir, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, errState
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errState
	}
	name := filepath.Join(dir, filepath.Base(path)+".gateway.lock")
	if info, err := os.Lstat(name); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return nil, errState
		}
	} else if !os.IsNotExist(err) {
		return nil, errState
	}
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, errState
	}
	opened, err := f.Stat()
	current, lookupErr := os.Lstat(name)
	if err != nil || lookupErr != nil || !current.Mode().IsRegular() || current.Mode().Perm()&0077 != 0 || !os.SameFile(opened, current) {
		_ = f.Close()
		return nil, errState
	}
	if err := lockFile(f); err != nil {
		_ = f.Close()
		return nil, errors.New("source state is already in use or could not be locked")
	}
	return f, nil
}
