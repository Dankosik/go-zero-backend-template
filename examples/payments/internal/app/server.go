package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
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

// The local demo shares one configured actor across requests. A product must
// authenticate each caller and authorize the order before accepting payment.
type demoServer struct {
	service *svc.Service
	actor   svc.Actor
	limit   int64
}

func Mount(c local.Config, service *svc.Service, actor svc.Actor) (*web.Server, error) {
	if service == nil {
		return nil, ErrConfig
	}
	mux := http.NewServeMux()
	api.HandlerWithOptions(&demoServer{service: service, actor: actor, limit: c.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
	return web.New(c.Server(), mux, web.WithNoStore(), web.WithReady(service.Ready))
}

func (s *demoServer) StartPayment(w http.ResponseWriter, r *http.Request, _ api.StartPaymentParams) {
	key, err := idempotency.Key(r.Header)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	opRef := idempotency.Scope{
		TenantID:    s.actor.TenantID,
		PrincipalID: s.actor.PrincipalID,
		Operation:   svc.OperationStartPayment,
		Key:         key,
	}.Ref()
	ctx := correlation.WithOperationRef(r.Context(), opRef)
	var req api.StartPaymentRequest
	if !web.Decode(w, r, s.limit, &req) {
		return
	}
	if req.PaymentToken == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	accepted, outcome, err := s.service.StartPayment(ctx, s.actor, key, svc.StartRequest{
		ReservationID: req.ReservationID, OrderID: req.OrderID,
		AmountMinor: req.AmountMinor, Currency: req.Currency,
		PaymentToken: *req.PaymentToken, PayBySeconds: req.PayBySeconds,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	slog.InfoContext(ctx, "payment start", slog.String("op_outcome", string(outcome)))
	w.Header().Set("Retry-After", "1")
	web.JSON(w, http.StatusAccepted, accepted, "/v1/payments/"+accepted.PaymentID)
}

func (s *demoServer) GetPayment(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	if !web.NoBody(w, r) {
		return
	}
	if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 || !strict.ValidUUID(id) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	view, err := s.service.GetPayment(r.Context(), s.actor, id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if view.Status == "pending" || view.Status == "processing" {
		w.Header().Set("Retry-After", "1")
	}
	web.JSON(w, http.StatusOK, view, "")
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

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	if pgproblem.Handle(r.Context(), w, err) {
		return
	}
	switch {
	case errors.Is(err, svc.ErrInvalid):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrConflict):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, svc.ErrDependencyTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		web.DependencyUnavailable(w)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
