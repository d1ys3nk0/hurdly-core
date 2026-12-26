//go:build !darwin && !linux

package watchdog

import (
	"errors"
	"os"
)

// Fail closed where a nonblocking, no-follow status open is not implemented.
func openStatus(string) (*os.File, error) {
	return nil, errors.New("watchdog status reading unsupported on this platform")
}
