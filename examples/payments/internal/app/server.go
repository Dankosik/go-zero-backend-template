package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	local.Config `yaml:",inline"`
	Postgres     postgres.Config   `yaml:"Postgres"`
	Telemetry    *telemetry.Config `yaml:"Telemetry"`
	TenantID     string            `yaml:"TenantID"`
	PrincipalID  string            `yaml:"PrincipalID"`
}

var ErrConfig = errors.New("configuration_invalid")

func Failure(err error) string {
	switch {
	case errors.Is(err, web.ErrServe):
		return web.ErrServe.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	}
	for _, known := range []error{telemetry.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, web.ErrListen, ErrConfig} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout"
	case postgres.Unavailable:
		return "postgres_unavailable"
	default:
		return "unexpected_error"
	}
}

func LoadConfig(args []string) (Config, error) {
	file, err := local.ParseConfigFlag("payments-api", "", args)
	var c Config
	if err != nil {
		return Config{}, ErrConfig
	}
	if err := local.Load(file, &c); err != nil {
		if errors.Is(err, telemetry.ErrConfig) {
			return Config{}, fmt.Errorf("%w: %w", ErrConfig, telemetry.ErrConfig)
		}
		return Config{}, ErrConfig
	}
	return c, nil
}

func (c Config) Validate() error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	if time.Duration(c.TimeoutMillis)*time.Millisecond <= svc.WriteReserve {
		return errors.New("timeout must exceed postgres write reserve")
	}
	if !strict.ValidUUID(c.TenantID) || !strict.ValidUUID(c.PrincipalID) {
		return errors.New("tenant and principal IDs must be canonical UUIDs")
	}
	if c.Telemetry != nil {
		if err := c.Telemetry.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func Mount(c local.Config, service *svc.Service, actor svc.Actor) (*web.Server, error) {
	if service == nil {
		return nil, ErrConfig
	}
	mux := http.NewServeMux()
	api.HandlerWithOptions(&demoServer{service: service, actor: actor, limit: c.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
	return web.New(c.Server(), mux, web.WithNoStore(), web.WithReady(service.Ready))
}

func Run(ctx context.Context, c Config) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: "payments", ServiceName: "payments-api", StartupTimeout: 10 * time.Second,
		Postgres: c.Postgres, Telemetry: c.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
		service, err := svc.New(pool)
		if err != nil {
			return nil, nil, err
		}
		if err := service.CheckAccess(startup); err != nil {
			return nil, nil, err
		}
		server, err := Mount(c.Config, service, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
		return server, nil, err
	})
}
