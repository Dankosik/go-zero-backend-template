package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	local.Server `yaml:",inline"`
	TLS          web.TLS           `yaml:"TLS"`
	Postgres     postgres.Config   `yaml:"Postgres"`
	Telemetry    *telemetry.Config `yaml:"Telemetry"`
	TeamID       string            `yaml:"TeamID"`
	Identity     struct {
		identity.TrustSource `yaml:",inline"`
		identity.Profile     `yaml:",inline"`
	} `yaml:"Identity"`
}

var ErrConfig = errors.New("configuration_invalid")

func LoadConfig(args []string) (Config, error) {
	file, err := local.ParseConfigFlag("invitations", "", args)
	if err != nil {
		return Config{}, ErrConfig
	}
	var c Config
	if local.Load(file, &c) != nil {
		return Config{}, ErrConfig
	}
	return c, nil
}

func Main(buildDelivery func() (*Delivery, error)) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	if err := runMain(buildDelivery); err != nil {
		phase, cause := Failure(err)
		fmt.Fprintf(os.Stderr, "invitations phase=%s outcome=failed cause=%s\n", phase, cause)
		os.Exit(1)
	}
}

func runMain(buildDelivery func() (*Delivery, error)) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c, err := LoadConfig(os.Args[1:])
	if err != nil {
		return err
	}
	var delivery *Delivery
	if buildDelivery != nil {
		delivery, err = buildDelivery()
		if err != nil {
			return err
		}
	}
	return Run(ctx, c, delivery)
}

func Failure(err error) (phase, cause string) {
	switch {
	case errors.Is(err, web.ErrServe):
		return "serve", "serve_failed"
	case errors.Is(err, context.Canceled):
		return "startup", "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup", "startup_timeout"
	case errors.Is(err, svc.ErrDependencyTimeout):
		return "startup", "postgres_timeout"
	case errors.Is(err, svc.ErrDependencyUnavailable):
		return "startup", "postgres_unavailable"
	case errors.Is(err, identity.ErrUnavailable):
		return "startup", web.ErrTrust.Error()
	}
	for _, known := range []error{ErrConfig, telemetry.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, identity.ErrConfig, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, known) {
			return "startup", known.Error()
		}
	}
	return "lifecycle", "unexpected_error"
}

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.TimeoutMillis <= svc.WriteReserve.Milliseconds() {
		return errors.New("TimeoutMillis must leave time for a write")
	}
	if err := c.Identity.TrustSource.Validate(); err != nil {
		return err
	}
	if err := c.Identity.Profile.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		if err := c.Telemetry.Validate(); err != nil {
			return err
		}
	}
	return nil
}

type Delivery struct {
	AccessSQL string
	Enqueue   func(context.Context, pgx.Tx, string) error
}

func Run(ctx context.Context, c Config, delivery *Delivery) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if delivery != nil && (delivery.Enqueue == nil || delivery.AccessSQL == "") {
		return ErrConfig
	}
	startup, cancelStartup := context.WithTimeout(ctx, 3*time.Second)
	defer cancelStartup()
	var telCfg telemetry.Config
	if c.Telemetry != nil {
		telCfg = *c.Telemetry
	}
	tel, err := telemetry.Start(startup, "invitations", telCfg)
	if err != nil {
		return err
	}
	var (
		pool            *pgxpool.Pool
		stopPoolMetrics func()
		trust           *identity.Trust
		server          *web.Server
	)
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		if stopPoolMetrics != nil {
			stopPoolMetrics()
		}
		if pool != nil {
			pool.Close()
			fmt.Fprintln(os.Stderr, "invitations phase=postgres_closed")
		}
		if trust != nil {
			trust.Close()
			fmt.Fprintln(os.Stderr, "invitations phase=trust_closed")
		}
		_ = tel.Shutdown(500 * time.Millisecond)
		if server != nil {
			fmt.Fprintln(os.Stderr, "invitations phase=logger_closing")
		}
	}()
	pool, err = postgres.NewPool(startup, "invitations", c.Postgres)
	if err != nil {
		return err
	}
	stopPoolMetrics = postgres.ObservePool(pool, "app")
	trust, err = identity.OpenTrust(c.Identity.TrustSource)
	if err != nil {
		return err
	}
	invitations := svc.Invitations{DB: pool}
	if delivery != nil {
		invitations.AfterCreate = delivery.Enqueue
		invitations.DeliveryAccessSQL = delivery.AccessSQL
	}
	server, err = Mount(startup, c, trust, invitations)
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	cancelStartup()
	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(ctx, func() {
		defer close(noticeDone)
		fmt.Fprintln(os.Stderr, "invitations phase=stopping")
	})
	serveErr := server.Serve(ctx)
	if !stopNotice() {
		<-noticeDone
	}
	if serveErr != nil {
		return serveErr
	}
	fmt.Fprintf(os.Stderr, "invitations phase=users_done acquired=%d\n", pool.Stat().AcquiredConns())
	return nil
}

func Mount(startup context.Context, c Config, trust *identity.Trust, invitations svc.Invitations) (*web.Server, error) {
	auth, err := identity.Bearer(trust, c.Identity.Profile, string(svc.GetInvitation))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConfig, err)
	}
	service, err := svc.NewServiceContext(c.MaxBytes, c.TeamID, invitations)
	if err != nil {
		return nil, ErrConfig
	}
	if err := invitations.CheckStartup(startup); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	handler.Mount(mux, service)
	return web.NewWithAuth(
		startup,
		c.Server,
		mux,
		auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(c.TLS),
		web.WithReady(invitations.Ready),
	)
}
