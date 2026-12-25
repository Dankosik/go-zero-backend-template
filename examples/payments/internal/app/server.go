package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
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
	flags := flag.NewFlagSet("payments-api", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "payments api configuration")
	var c Config
	if flags.Parse(args) != nil || flags.NArg() != 0 || local.Load(*file, &c) != nil {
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
	server, err := web.NewNoStore("payments-api", c, service.Ready)
	if err != nil {
		return nil, err
	}
	getBind := web.Bind[struct {
		ID string `path:"id"`
	}]()
	server.Routes.AddRoutes([]rest.Route{
		{
			Method: http.MethodPost,
			Path:   "/v1/payments",
			Handler: func(w http.ResponseWriter, r *http.Request) {
				key, err := idempotency.Key(r.Header)
				if err != nil {
					web.Problem(w, http.StatusBadRequest)
					return
				}
				opRef := idempotency.Scope{
					TenantID:    actor.TenantID,
					PrincipalID: actor.PrincipalID,
					Operation:   svc.OperationStartPayment,
					Key:         key,
				}.Ref()
				web.ObserveOperation(w, opRef, "")
				var req svc.StartRequest
				if !web.Decode(w, r, c.MaxBytes, &req) {
					return
				}
				accepted, outcome, err := service.StartPayment(r.Context(), actor, key, req)
				if err != nil {
					web.ObserveOperation(w, opRef, errorOutcome(err))
					writeError(w, r, err)
					return
				}
				web.ObserveOperation(w, opRef, local.OperationOutcome(outcome))
				web.JSON(w, http.StatusAccepted, accepted, "/v1/payments/"+accepted.PaymentID)
			},
		},
		{
			Method: http.MethodGet,
			Path:   "/v1/payments/:id",
			Handler: func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID string `path:"id"`
				}
				if !getBind(w, r, 0, &req) {
					return
				}
				if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 || !strict.ValidUUID(req.ID) {
					web.Problem(w, http.StatusBadRequest)
					return
				}
				view, err := service.GetPayment(r.Context(), actor, req.ID)
				if err != nil {
					writeError(w, r, err)
					return
				}
				if view.Status == "pending" || view.Status == "processing" {
					w.Header().Set("Retry-After", "1")
				}
				web.JSON(w, http.StatusOK, view, "")
			},
		},
	})
	return server, nil
}

func Run(ctx context.Context, c Config) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	startup, cancelStartup := context.WithTimeout(ctx, 10*time.Second)
	defer cancelStartup()
	var telCfg telemetry.Config
	if c.Telemetry != nil {
		telCfg = *c.Telemetry
	}
	var server *web.Server
	defer func() {
		if server != nil {
			server.Routes.Stop()
		}
	}()
	tel, err := telemetry.Start(startup, "payments-api", telCfg)
	if err != nil {
		return err
	}
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		_ = tel.Shutdown(500 * time.Millisecond)
	}()
	pool, err := postgres.NewPool(startup, "payments", c.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	stopMetrics := postgres.ObservePool(pool, "app")
	defer stopMetrics()
	service, err := svc.New(pool)
	if err != nil {
		return err
	}
	if err := service.CheckAccess(startup); err != nil {
		return err
	}
	server, err = Mount(c.Config, service, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	cancelStartup()
	return server.Serve(ctx)
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, svc.ErrInvalid):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrConflict):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, svc.ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, context.Canceled):
		if r.Context().Err() == nil {
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.DependencyUnavailable(w)
	}
}

func errorOutcome(err error) local.OperationOutcome {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return local.OutcomeUnknown
	case errors.Is(err, idempotency.ErrMismatch):
		return local.OutcomeMismatch
	case errors.Is(err, svc.ErrForbidden):
		return local.OutcomeDenied
	case errors.Is(err, svc.ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return local.OutcomeTimeout
	case errors.Is(err, context.Canceled):
		return local.OutcomeCanceled
	case errors.Is(err, svc.ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget):
		return local.OutcomeUnavailable
	default:
		return local.OutcomeAborted
	}
}
