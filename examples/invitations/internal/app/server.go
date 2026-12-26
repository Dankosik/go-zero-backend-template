package app

import (
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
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

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Scope: string(svc.GetInvitation), WriteReserve: svc.WriteReserve,
	}
}

func Main(profile svc.Profile) {
	bearerapi.Main(Options(), Mount(profile))
}

func Mount(profile svc.Profile) bearerapi.Mount[Config] {
	return Routes(profile, handler.Mount)
}

func Routes(profile svc.Profile, register func(*http.ServeMux, *svc.ServiceContext)) bearerapi.Mount[Config] {
	if profile == nil || register == nil {
		return nil
	}
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, extra *proc.Scope) (bearerapi.Checks, error) {
		inv, err := profile(extra, pool)
		if err != nil {
			return bearerapi.Checks{}, err
		}
		service, err := svc.NewServiceContext(c.MaxBytes, c.TeamID, inv)
		if err != nil {
			return bearerapi.Checks{}, bearerapi.ErrConfig
		}
		register(mux, service)
		return bearerapi.Checks{Schema: inv.CheckSchema, Access: inv.CheckStoreAccess}, nil
	}
}
