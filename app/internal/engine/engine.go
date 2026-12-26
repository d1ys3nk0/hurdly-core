// Package engine owns the embedded sing-box instance.
package engine

import (
	"context"
	"fmt"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/service"
)

// Start constructs and starts an engine from a sing-box JSON configuration.
func Start(ctx context.Context, data []byte) (*box.Box, error) {
	ctx = include.Context(service.ExtendContext(ctx))
	options, err := json.UnmarshalExtendedContext[option.Options](ctx, data)
	if err != nil {
		return nil, fmt.Errorf("decode configuration: %w", err)
	}
	instance, err := box.New(box.Options{Context: ctx, Options: options})
	if err != nil {
		return nil, fmt.Errorf("create engine: %w", err)
	}
	if err = instance.Start(); err != nil {
		_ = instance.Close()
		return nil, fmt.Errorf("start engine: %w", err)
	}
	return instance, nil
}

// Check constructs the engine without opening listeners or devices.
func Check(data []byte) error {
	ctx := include.Context(service.ExtendContext(context.Background()))
	options, err := json.UnmarshalExtendedContext[option.Options](ctx, data)
	if err != nil {
		return fmt.Errorf("decode configuration: %w", err)
	}
	instance, err := box.New(box.Options{Context: ctx, Options: options})
	if err != nil {
		return fmt.Errorf("create engine: %w", err)
	}
	return instance.Close()
}
