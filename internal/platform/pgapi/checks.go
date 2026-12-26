package pgapi

import (
	"context"
	"errors"
)

type Checks struct {
	Schema func(context.Context) error
	Access func(context.Context) error
}

func (c Checks) Startup(ctx context.Context) error {
	if c.Schema == nil || c.Access == nil {
		return errors.New("schema and access checks required")
	}
	if err := c.Schema(ctx); err != nil {
		return err
	}
	return c.Access(ctx)
}

func (c Checks) Ready(ctx context.Context) bool {
	return c.Schema != nil && c.Access != nil && c.Access(ctx) == nil
}
