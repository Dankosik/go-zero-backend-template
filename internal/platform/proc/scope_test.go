package proc_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"example.com/backend/internal/platform/proc"
)

func TestResourcesFrozenAfterAssembly(t *testing.T) {
	var saved *proc.Scope
	var closed []int
	var calls int
	down := errors.New("down")
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		saved = extra
		if err := extra.OnClose(func() { closed = append(closed, 1) }); err != nil {
			return err
		}
		if err := extra.OnClose(func() { closed = append(closed, 2) }); err != nil {
			return err
		}
		return extra.Require(func(context.Context) error {
			calls++
			if calls == 1 {
				return down
			}
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if saved.Require(func(context.Context) error { return down }) == nil || saved.OnClose(func() { closed = append(closed, 3) }) == nil {
		t.Fatal("late registration accepted")
	}
	if !errors.Is(resources.CheckAccess(t.Context()), down) || resources.CheckAccess(t.Context()) != nil || calls != 2 {
		t.Fatal("expected current access once per check")
	}
	resources.Close()
	if !slices.Equal(closed, []int{2, 1}) {
		t.Fatalf("cleanup order %v", closed)
	}
}
