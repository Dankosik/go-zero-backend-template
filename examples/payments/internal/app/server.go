package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"time"

	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
)

type Config struct {
	local.Config
	Postgres    postgres.Config
	Telemetry   *telemetry.Config
	TenantID    string
	PrincipalID string
}

var ErrConfig = errors.New("configuration_invalid")

func LoadConfig(args []string) (Config, error) {
	flags := flag.NewFlagSet("payments-api", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "payments api configuration")
	var c Config
	if flags.Parse(args) != nil || flags.NArg() != 0 || local.LoadWithOptional(*file, &c) != nil {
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
	if !validUUID(c.TenantID) || !validUUID(c.PrincipalID) {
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
				web.ObserveOperation(w, opRef, string(outcome))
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
				if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 || !validUUID(req.ID) {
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

func Run(startup context.Context, c Config) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	var telCfg telemetry.Config
	if c.Telemetry != nil {
		telCfg = *c.Telemetry
	}
	tel, err := telemetry.Start(startup, "payments-api", telCfg)
	if err != nil {
		return err
	}
	pool, err := postgres.NewPool(startup, "payments", c.Postgres)
	if err != nil {
		_ = tel.Shutdown(500 * time.Millisecond)
		return err
	}
	stopMetrics := postgres.ObservePool(pool, "app")
	var server *web.Server
	defer func() {
		stopMetrics()
		pool.Close()
		_ = tel.Shutdown(500 * time.Millisecond)
		if server != nil {
			server.Routes.Stop()
		}
	}()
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
	return server.Serve(startup)
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, svc.ErrInProgress):
		web.InProgress(w)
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

func errorOutcome(err error) string {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return string(idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		return string(idempotency.OutcomeMismatch)
	case errors.Is(err, svc.ErrInProgress):
		return string(idempotency.OutcomeInProgress)
	case errors.Is(err, svc.ErrForbidden):
		return string(idempotency.OutcomeDenied)
	case errors.Is(err, svc.ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, svc.ErrDependencyUnavailable):
		return "unavailable"
	default:
		return string(idempotency.OutcomeAborted)
	}
}

func validUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
