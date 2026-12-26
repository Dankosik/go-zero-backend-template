package svc

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/proc"
)

type EnqueueTx = func(context.Context, pgx.Tx, string) error

type Profile func(*proc.Scope, *pgxpool.Pool) (Invitations, error)

func NoDelivery(_ *proc.Scope, pool *pgxpool.Pool) (Invitations, error) {
	return Invitations{DB: pool}, nil
}

func WithDelivery(attach func(*proc.Scope, *pgxpool.Pool) (EnqueueTx, error)) Profile {
	return func(extra *proc.Scope, pool *pgxpool.Pool) (Invitations, error) {
		if attach == nil {
			return Invitations{}, proc.ErrRegistration
		}
		enqueue, err := attach(extra, pool)
		if err != nil {
			return Invitations{}, err
		}
		if enqueue == nil {
			return Invitations{}, proc.ErrRegistration
		}
		return Invitations{DB: pool, enqueueNewTx: enqueue}, nil
	}
}

func (p Profile) Open(pool *pgxpool.Pool) (Invitations, error) {
	if p == nil || pool == nil {
		return Invitations{}, proc.ErrRegistration
	}
	var inv Invitations
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		var err error
		inv, err = p(extra, pool)
		return err
	})
	if err != nil {
		resources.Close()
		return Invitations{}, err
	}
	inv.resources = resources
	return inv, nil
}

func (inv Invitations) Close() {
	if inv.resources != nil {
		inv.resources.Close()
	}
}
