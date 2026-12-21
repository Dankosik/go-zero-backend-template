package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"runtime/debug"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

type config struct {
	local.Server
	TLS       web.TLS
	TokenFile string
	Postgres  postgres.Config
}

var (
	errConfig  = errors.New("configuration_invalid")
	errConnect = errors.New("postgres_unavailable")
	errAccess  = errors.New("postgres_access_failed")
)

func (c config) Validate() error {
	return web.ValidateHTTPS(c.Server)
}

func phase(name string) {
	revision := "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, field := range info.Settings {
			if field.Key == "vcs.revision" {
				revision = field.Value
			}
		}
	}
	fmt.Fprintf(os.Stderr, "protected revision=%s phase=%s\n", revision, name)
}

func main() {
	if err := start(); err != nil {
		phase(failure(err))
		os.Exit(1)
	}
}

func failure(err error) string {
	if errors.Is(err, errConnect) {
		return postgresReason(err)
	}
	if errors.Is(err, context.Canceled) {
		return "startup_canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "startup_timeout"
	}
	for _, reason := range []error{errConfig, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, reason) {
			return reason.Error()
		}
	}
	return "serve_failed"
}

func postgresReason(err error) string {
	if errors.Is(err, postgres.ErrConfig) {
		return errConfig.Error()
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return "postgres_trust_failed"
	}
	pg, _ := errors.AsType[*pgconn.PgError](err)
	if errors.Is(err, postgres.ErrTarget) || pg != nil && (pg.Code == "28P01" || pg.Code == "28000" || pg.Code == "42501" || pg.Code == "42P01" || pg.Code == "42703") {
		return errAccess.Error()
	}
	if _, ok := errors.AsType[pgx.ScanArgError](err); ok {
		return errAccess.Error()
	}
	return errConnect.Error()
}

func databaseFailure(ctx context.Context, err error) error {
	if interrupted := ctx.Err(); interrupted != nil {
		return errors.Join(interrupted, err)
	}
	return errors.Join(errConnect, err)
}

func start() error {
	proc.AddWrapUpListener(func() { phase("stopping") })
	startup, cancel := local.Startup(3 * time.Second)
	defer cancel()
	flags := flag.NewFlagSet("protected", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	var c config
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || local.Load(*file, &c) != nil {
		return errConfig
	}
	return run(startup, c)
}

func run(startup context.Context, c config) error {
	pool, err := postgres.NewPool(startup, "notes", c.Postgres)
	if err != nil {
		return databaseFailure(startup, err)
	}
	var server *web.Server
	defer func() {
		pool.Close()
		phase("postgres_closed")
		if server != nil {
			phase("logger_closing")
			server.Routes.Stop()
		}
	}()
	if err := pool.Ping(startup); err != nil {
		return databaseFailure(startup, err)
	}
	phase("postgres_connected")
	read := func(ctx context.Context) (string, error) {
		var title string
		err := pool.QueryRow(ctx, "SELECT title FROM app.note WHERE space_id=1 AND id=1").Scan(&title)
		return title, err
	}
	check := func(ctx context.Context) error {
		_, err := read(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if err := check(startup); err != nil {
		return databaseFailure(startup, err)
	}
	server, err = web.NewProtected(startup, "protected", c.Server, c.TLS, fixtureVerifier(c.TokenFile), func(ctx context.Context) bool { return check(ctx) == nil })
	if err != nil {
		return err
	}
	server.Routes.AddRoute(rest.Route{Method: http.MethodGet, Path: "/v1/note", Handler: func(w http.ResponseWriter, r *http.Request) {
		if !web.NoBody(w, r) {
			return
		}
		title, err := read(r.Context())
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			web.Problem(w, http.StatusNotFound)
		case err != nil:
			web.DependencyUnavailable(w)
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, map[string]string{"title": title})
		}
	}})
	if err := server.Serve(startup); err != nil {
		return err
	}
	phase("users_done")
	return nil
}

func fixtureVerifier(file string) web.Verifier {
	validToken := regexp.MustCompile(`^[A-Za-z0-9._~+/-]{26,}=*$`)
	current := func() string {
		var key struct {
			Token   string `json:"token"`
			Expires int64  `json:"expires"`
		}
		if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
			return ""
		}
		data, err := os.ReadFile(file)
		if err != nil || json.Unmarshal(data, &key, json.RejectUnknownMembers(true)) != nil ||
			!validToken.MatchString(key.Token) || time.Now().Unix() >= key.Expires {
			return ""
		}
		return key.Token
	}
	return web.Verifier{
		Ready: func(context.Context) bool { return current() != "" },
		Authenticate: func(r *http.Request) (*http.Request, error) {
			token := current()
			if token == "" {
				return nil, web.ErrTrust
			}
			values := r.Header.Values("Authorization")
			if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte("Bearer "+token)) != 1 {
				return nil, nil
			}
			return r, nil
		},
	}
}
