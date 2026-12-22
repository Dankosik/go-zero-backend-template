package app

import (
	"context"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/proc"

	"example.com/backend/examples/booking"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	local.Server
	TLS       web.TLS
	Postgres  postgres.Config
	Telemetry *telemetry.Config
	Identity  struct {
		identity.Profile
		Issuer string
		CAFile string
	}
}

var ErrConfig = errors.New("configuration_invalid")

func LoadConfig(args []string) (Config, error) {
	flags := flag.NewFlagSet("booking", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	var c Config
	if flags.Parse(args) != nil || flags.NArg() != 0 || local.LoadWithOptional(*file, &c) != nil {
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
	}
	for _, known := range []error{ErrConfig, telemetry.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, web.ErrTrust, web.ErrListen} {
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
	if err := c.Identity.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		if err := c.Telemetry.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (c Config) openTrust() (*identity.Trust, error) {
	if info, err := os.Stat(c.Identity.CAFile); err != nil || !info.Mode().IsRegular() {
		return nil, web.ErrTrust
	}
	ca, err := os.ReadFile(c.Identity.CAFile)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, web.ErrTrust
	}
	trust, err := identity.NewTrust(identity.Config{
		Issuer: c.Identity.Issuer, Roots: roots, Timeout: time.Second, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour,
	})
	if err != nil {
		return nil, ErrConfig
	}
	return trust, nil
}

func Run(startup context.Context, c Config, delivery *booking.Delivery) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if err := delivery.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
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
	trust, err = c.openTrust()
	if err != nil {
		return err
	}
	server, err = booking.NewProtectedAPIWithDelivery(startup, c.Server, c.TLS, c.Identity.Profile, "booking.read", trust, pool, delivery)
	if err != nil {
		return err
	}
	proc.AddWrapUpListener(func() { fmt.Fprintln(os.Stderr, "booking phase=stopping") })
	if err := server.Serve(startup); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "booking phase=users_done acquired=%d\n", pool.Stat().AcquiredConns())
	return nil
}
