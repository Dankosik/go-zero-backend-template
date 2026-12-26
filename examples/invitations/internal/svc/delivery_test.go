package svc_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/proc"
)

func TestOpenedInvitationsClosesDeliveryResources(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/invitations")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	attachFailed := errors.New("delivery attachment failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "opened"},
		{name: "attachment failure", err: attachFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var released []string
			profile := svc.WithDelivery(func(scope *proc.Scope, _ *pgxpool.Pool) (svc.EnqueueTx, error) {
				if err := scope.OnClose(func() { released = append(released, "first") }); err != nil {
					return nil, err
				}
				if err := scope.OnClose(func() { released = append(released, "second") }); err != nil {
					return nil, err
				}
				return func(context.Context, pgx.Tx, string) error { return nil }, tc.err
			})
			opened, err := profile.Open(pool)
			if !errors.Is(err, tc.err) {
				t.Fatalf("Open returned %v, want %v", err, tc.err)
			}
			if tc.err == nil {
				if len(released) != 0 {
					t.Fatalf("Open released resources on success: %v", released)
				}
				opened.Close()
				opened.Close()
			}
			if want := []string{"second", "first"}; !slices.Equal(released, want) {
				t.Fatalf("released %v, want %v", released, want)
			}
		})
	}
}

func TestOpenedInvitationsRefusesIncompleteAssembly(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/invitations")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	opened, err := svc.Profile(svc.NoDelivery).Open(pool)
	if err != nil || opened.Service().DB != pool {
		t.Fatalf("opening without delivery returned %v", err)
	}
	t.Cleanup(opened.Close)

	released := false
	incomplete := svc.Profile(func(scope *proc.Scope, _ *pgxpool.Pool) (svc.Invitations, error) {
		return svc.Invitations{}, scope.OnClose(func() { released = true })
	})
	if opened, err := incomplete.Open(pool); opened != nil || !errors.Is(err, proc.ErrRegistration) || !released {
		t.Fatalf("incomplete Open returned %v, %v, released=%t", opened, err, released)
	}
	for _, unopened := range []*svc.OpenedInvitations{nil, {}} {
		if err := unopened.CheckStartup(t.Context()); !errors.Is(err, proc.ErrRegistration) || unopened.Ready(t.Context()) {
			t.Fatalf("unopened profile returned %v or reported ready", err)
		}
		unopened.Close()
	}
}
