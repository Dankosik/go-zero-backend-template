package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/svc"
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
	Identity     struct {
		identity.TrustSource `yaml:",inline"`
		identity.Profile     `yaml:",inline"`
	} `yaml:"Identity"`
}

var ErrConfig = errors.New("configuration_invalid")

func LoadConfig(args []string) (Config, error) {
	flags := flag.NewFlagSet("booking", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	var c Config
	if flags.Parse(args) != nil || flags.NArg() != 0 || local.Load(*file, &c) != nil {
		return Config{}, ErrConfig
	}
	return c, nil
}

func Failure(err error) (phase, cause string) {
	switch {
	case errors.Is(err, web.ErrServe):
		return "serve", "serve_failed"
	case errors.Is(err, context.Canceled):
		return "startup", "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup", "startup_timeout"
	case errors.Is(err, identity.ErrUnavailable):
		return "startup", web.ErrTrust.Error()
	}
	for _, known := range []error{ErrConfig, telemetry.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, identity.ErrConfig, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, known) {
			return "startup", known.Error()
		}
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "startup", "postgres_timeout"
	case postgres.Unavailable:
		return "startup", "postgres_unavailable"
	default:
		return "lifecycle", "unexpected_error"
	}
}

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if err := svc.ValidateWriteTimeout(c.TimeoutMillis); err != nil {
		return err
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

func Run(ctx context.Context, c Config, delivery *booking.Delivery) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if err := delivery.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	startup, cancelStartup := context.WithTimeout(ctx, 3*time.Second)
	defer cancelStartup()
	var telCfg telemetry.Config
	if c.Telemetry != nil {
		telCfg = *c.Telemetry
	}
	tel, err := telemetry.Start(startup, "booking-api", telCfg)
	if err != nil {
		return err
	}
	pool, err := postgres.NewPool(startup, "booking", c.Postgres)
	if err != nil {
		_ = tel.Shutdown(500 * time.Millisecond) //nolint:contextcheck // detached telemetry flush during shutdown
		return err
	}
	stopPoolMetrics := postgres.ObservePool(pool, "app")
	var server *web.Server
	var trust *identity.Trust
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		stopPoolMetrics()
		pool.Close()
		fmt.Fprintln(os.Stderr, "booking phase=postgres_closed")
		if trust != nil {
			trust.Close()
			fmt.Fprintln(os.Stderr, "booking phase=trust_closed")
		}
		_ = tel.Shutdown(500 * time.Millisecond)
		if server != nil {
			fmt.Fprintln(os.Stderr, "booking phase=logger_closing")
			server.Routes.Stop()
		}
	}()
	trust, err = identity.OpenTrust(c.Identity.TrustSource)
	if err != nil {
		return err
	}
	server, err = booking.NewProtectedAPI(startup, booking.ProtectedAPIConfig{
		Server:   c.Server,
		TLS:      c.TLS,
		Profile:  c.Identity.Profile,
		Scope:    "booking.read",
		Trust:    trust,
		Pool:     pool,
		Delivery: delivery,
	})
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
		fmt.Fprintln(os.Stderr, "booking phase=stopping")
	})
	serveErr := server.Serve(ctx)
	if !stopNotice() {
		<-noticeDone
	}
	if serveErr != nil {
		return serveErr
	}
	fmt.Fprintf(os.Stderr, "booking phase=users_done acquired=%d\n", pool.Stat().AcquiredConns())
	return nil
}
