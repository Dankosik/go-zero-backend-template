package main

import (
	"context"
	"crypto/subtle"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/app"
	"example.com/backend/tests/adoption/invitations/internal/svc"
)

type config struct {
	app.Config
	TokenFile string
}

func main() {
	if err := start(); err != nil {
		phase, cause := failure(err)
		fmt.Fprintf(os.Stderr, "invitations phase=%s outcome=failed cause=%s\n", phase, cause)
		os.Exit(1)
	}
}

func failure(err error) (phase, cause string) {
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
	}
	for _, known := range []error{app.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, known) {
			return "startup", known.Error()
		}
	}
	return "lifecycle", "unexpected_error"
}

func start() error {
	startup, cancel := local.Startup(3 * time.Second)
	defer cancel()
	flags := flag.NewFlagSet("invitations", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	var c config
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || local.Load(*file, &c) != nil {
		return app.ErrConfig
	}
	return app.Run(startup, c.Config, fixtureVerifier(c.TokenFile), app.Access{Auth: requireActor, Authorize: authorize})
}

type accessKey struct{}

type access struct {
	actor svc.Actor
	deny  bool
}

type credential struct {
	Token       string `json:"token"`
	Expires     int64  `json:"expires"`
	TenantID    string `json:"tenant_id"`
	PrincipalID string `json:"principal_id"`
	Deny        bool   `json:"deny"`
}

func fixtureVerifier(file string) web.Verifier {
	validToken := regexp.MustCompile(`^[A-Za-z0-9._~+/-]{26,}=*$`)
	current := func() *credential {
		var key credential
		if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(file)
		if err != nil || json.Unmarshal(data, &key, json.RejectUnknownMembers(true)) != nil ||
			!validToken.MatchString(key.Token) || time.Now().Unix() >= key.Expires ||
			key.TenantID == "" || key.PrincipalID == "" {
			return nil
		}
		return &key
	}
	return web.Verifier{
		Ready: func(context.Context) bool { return current() != nil },
		Authenticate: func(r *http.Request) (*http.Request, error) {
			key := current()
			if key == nil {
				return nil, web.ErrTrust
			}
			values := r.Header.Values("Authorization")
			if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte("Bearer "+key.Token)) != 1 {
				return nil, nil
			}
			grant := access{actor: svc.Actor{TenantID: key.TenantID, PrincipalID: key.PrincipalID}, deny: key.Deny}
			return r.WithContext(context.WithValue(r.Context(), accessKey{}, grant)), nil
		},
	}
}

func requireActor(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Context().Value(accessKey{}).(access); !ok {
			web.Problem(w, http.StatusForbidden)
			return
		}
		next(w, r)
	}
}

func authorize(ctx context.Context, action svc.Action) (svc.Actor, error) {
	grant, ok := ctx.Value(accessKey{}).(access)
	if !ok || grant.deny || action != svc.CreateInvitation && action != svc.GetInvitation {
		return svc.Actor{}, svc.ErrForbidden
	}
	return grant.actor, nil
}
