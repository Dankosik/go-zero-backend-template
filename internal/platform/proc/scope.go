package proc

import (
	"context"
	"errors"
	"slices"
)

var ErrRegistration = errors.New("invalid resource registration")

type Scope struct {
	resources *Resources
}

type Resources struct {
	sealed  bool
	checks  []func(context.Context) error
	cleanup []func()
}

func Assemble(build func(*Scope) error) (*Resources, error) {
	resources := new(Resources)
	err := build(&Scope{resources: resources})
	resources.sealed = true
	return resources, err
}

func (s *Scope) Require(check func(context.Context) error) error {
	if s == nil || s.resources == nil || s.resources.sealed || check == nil {
		return ErrRegistration
	}
	s.resources.checks = append(s.resources.checks, check)
	return nil
}

func (s *Scope) OnClose(release func()) error {
	if s == nil || s.resources == nil || s.resources.sealed || release == nil {
		return ErrRegistration
	}
	s.resources.cleanup = append(s.resources.cleanup, release)
	return nil
}

func (r *Resources) CheckAccess(ctx context.Context) error {
	for _, check := range r.checks {
		if err := check(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r *Resources) Close() {
	for _, release := range slices.Backward(r.cleanup) {
		release()
	}
}
