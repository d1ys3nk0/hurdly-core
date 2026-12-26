//go:build !darwin && !linux

package management

import (
	"context"
	"errors"
)

func runHook(context.Context, string, []string) error {
	return errors.New("hooks unsupported on this platform")
}
