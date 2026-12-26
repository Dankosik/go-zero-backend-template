package app

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime/strict"
)

type Config struct {
	bearerapi.Config `yaml:",inline"`
	TeamID           string `yaml:"TeamID"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.TeamID) {
		return bearerapi.ErrConfig
	}
	return nil
}

type Delivery struct {
	AccessSQL string
	Enqueue   func(context.Context, pgx.Tx, string) error
}

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Scope: string(svc.GetInvitation), WriteReserve: svc.WriteReserve,
	}
}

func Main(buildDelivery func() (*Delivery, error)) {
	bearerapi.Main(Options(), Mount(buildDelivery))
}

func Mount(buildDelivery func() (*Delivery, error)) bearerapi.Mount[Config] {
	var delivery *Delivery
	if buildDelivery != nil {
		d, err := buildDelivery()
		if err != nil || d == nil || d.Enqueue == nil || d.AccessSQL == "" {
			return nil
		}
		delivery = d
	}
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, extra *proc.Scope) (pgapi.Checks, error) {
		inv := svc.Invitations{DB: pool}
		if delivery != nil {
			inv.AfterCreate = delivery.Enqueue
			inv.DeliveryAccessSQL = delivery.AccessSQL
			if err := extra.Require(inv.CheckDeliveryAccess); err != nil {
				return pgapi.Checks{}, err
			}
		}
		service, err := svc.NewServiceContext(c.MaxBytes, c.TeamID, inv)
		if err != nil {
			return pgapi.Checks{}, bearerapi.ErrConfig
		}
		handler.Mount(mux, service)
		return pgapi.Checks{Schema: inv.CheckSchema, Access: inv.CheckStoreAccess}, nil
	}
}
