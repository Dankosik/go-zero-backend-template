package bearerapi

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

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

var ErrConfig = errors.New("configuration_invalid")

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

type Options struct {
	Owner          string
	ServiceName    string
	Scope          string
	StartupTimeout time.Duration
	WriteReserve   time.Duration
}

type settings interface {
	base() Config
	Validate() error
}

func (c Config) base() Config { return c }

type Mount[C any] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (Checks, error)

func Main[C settings](opts Options, mount Mount[C]) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx, opts, os.Args[1:], mount)
	stop()
	if err != nil {
		phase, cause := Failure(err)
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s\n", opts.Owner, phase, cause)
		os.Exit(1)
	}
}

func execute[C settings](ctx context.Context, opts Options, args []string, mount Mount[C]) error {
	file, err := local.ParseConfigFlag(opts.Owner, "", args)
	var c C
	if err != nil || local.Load(file, &c) != nil {
		return ErrConfig
	}
	return Run(ctx, opts, c, mount)
}

func (opts Options) validate(c Config) error {
	if !identity.ValidScope(opts.Scope) || !telemetry.ValidServiceName(opts.ServiceName) || opts.StartupTimeout <= 0 {
		return ErrConfig
	}
	if opts.WriteReserve <= 0 || c.TimeoutMillis <= opts.WriteReserve.Milliseconds() || c.TLS.CertFile == "" || c.TLS.KeyFile == "" {
		return ErrConfig
	}
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return ErrConfig
	}
	if err := c.Identity.TrustSource.Validate(); err != nil {
		return errors.Join(ErrConfig, err)
	}
	if err := c.Identity.Profile.Validate(); err != nil {
		return errors.Join(ErrConfig, err)
	}
	if c.Telemetry != nil && c.Telemetry.Validate() != nil {
		return errors.Join(ErrConfig, telemetry.ErrConfig)
	}
	return nil
}

func Run[C settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	base := c.base()
	if err := opts.validate(base); err != nil {
		return err
	}
	if mount == nil || c.Validate() != nil {
		return ErrConfig
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout, Postgres: base.Postgres, Telemetry: base.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
		trust, err := identity.OpenTrust(base.Identity.TrustSource)
		if err != nil {
			return nil, nil, err
		}
		mux := http.NewServeMux()
		var checks Checks
		resources, err := proc.Assemble(func(extra *proc.Scope) error {
			if err := extra.OnClose(trust.Close); err != nil {
				return err
			}
			var err error
			checks, err = mount(mux, pool, c, extra)
			return err
		})
		var server *web.Server
		if err == nil {
			server, err = opts.newServer(startup, base, trust, mux, checks, resources)
		}
		return server, resources.Close, err
	})
}

func (opts Options) newServer(
	startup context.Context, base Config, trust *identity.Trust,
	mux *http.ServeMux, checks Checks, resources *proc.Resources,
) (*web.Server, error) {
	if err := checks.startup(startup); err != nil {
		return nil, err
	}
	if err := resources.CheckAccess(startup); err != nil {
		return nil, err
	}
	auth, err := identity.Bearer(trust, base.Identity.Profile, opts.Scope)
	if err != nil {
		return nil, err
	}
	return web.NewWithAuth(startup, base.Server, mux, auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(base.TLS),
		web.WithReady(checks.ready, func(ctx context.Context) bool { return resources.CheckAccess(ctx) == nil }),
	)
}

func Failure(err error) (phase, cause string) {
	switch {
	case errors.Is(err, web.ErrDrainTimeout):
		return "shutdown", web.ErrDrainTimeout.Error()
	case errors.Is(err, pgapi.ErrCleanupTimeout):
		return "shutdown", pgapi.ErrCleanupTimeout.Error()
	case errors.Is(err, web.ErrServe):
		return "serve", web.ErrServe.Error()
	default:
		return "startup", startupCause(err)
	}
}

func startupCause(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case pgconn.Timeout(err):
		return "postgres_timeout"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	case errors.Is(err, identity.ErrUnavailable):
		return web.ErrTrust.Error()
	}
	for _, known := range []error{telemetry.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, identity.ErrConfig, web.ErrTrust, web.ErrListen, ErrConfig} {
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
