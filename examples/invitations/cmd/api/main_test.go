package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

func TestCommandRejectsBadConfiguration(t *testing.T) {
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", dir+"/invitations", ".").CombinedOutput(); err != nil {
		t.Fatalf("build Invitations: %v\n%s", err, out)
	}
	settings, err := os.ReadFile("invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	badDB := strings.Replace(string(settings), "Database: invitations", "Database: other", 1)
	if err := os.WriteFile(dir+"/wrong.yaml", []byte(badDB), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/legacy.yaml", append(settings, "TokenFile: /config/canary\n"...), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		args  []string
		cause string
	}{
		{"missingFlag", nil, "configuration_invalid"},
		{"emptyFlag", []string{"-f", ""}, "configuration_invalid"},
		{"blankFlag", []string{"-f", "   "}, "configuration_invalid"},
		{"duplicateFlag", []string{"-f", dir + "/wrong.yaml", "-f", dir + "/wrong.yaml"}, "configuration_invalid"},
		{"unknownFlag", []string{"-f", dir + "/wrong.yaml", "-canary"}, "configuration_invalid"},
		{"extraArgument", []string{"-f", dir + "/wrong.yaml", "canary"}, "configuration_invalid"},
		{"missingFile", []string{"-f", dir + "/canary.yaml"}, "configuration_invalid"},
		{"fileIdentity", []string{"-f", dir + "/legacy.yaml"}, "configuration_invalid"},
		{"wrongDatabase", []string{"-f", dir + "/wrong.yaml"}, "postgres_config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output, err := exec.CommandContext(t.Context(), dir+"/invitations", tc.args...).CombinedOutput()
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || string(output) != "invitations phase=startup outcome=failed cause="+tc.cause+"\n" {
				t.Fatalf("expected exit 1 and only the safe startup diagnostic %q", tc.cause)
			}
		})
	}
}

func TestCommandFailureReasons(t *testing.T) {
	private := errors.New("private canary")
	for _, tc := range []struct {
		err          error
		phase, cause string
	}{
		{identity.ErrConfig, "startup", "identity_config"},
		{identity.ErrUnavailable, "startup", "trust_unavailable"},
		{web.ErrTrust, "startup", "trust_unavailable"},
		{web.ErrListen, "startup", "listen_failed"},
		{postgres.ErrTarget, "startup", "postgres_target"},
		{&pgconn.PgError{Code: pgerrcode.LockNotAvailable}, "startup", "postgres_unavailable"},
		{&pgconn.PgError{Code: pgerrcode.QueryCanceled}, "startup", "postgres_timeout"},
		{context.Canceled, "startup", "startup_canceled"},
		{errors.Join(&pgconn.PgError{Code: pgerrcode.QueryCanceled}, context.DeadlineExceeded), "startup", "startup_timeout"},
		{web.ErrServe, "serve", "serve_failed"},
		{errors.Join(web.ErrServe, web.ErrDrainTimeout, context.DeadlineExceeded), "shutdown", "http_drain_timeout"},
		{errors.Join(pgapi.ErrCleanupTimeout, context.DeadlineExceeded), "shutdown", "cleanup_timeout"},
		{private, "startup", "unexpected_error"},
	} {
		phase, cause := bearerapi.Failure(errors.Join(tc.err, private))
		if phase != tc.phase || cause != tc.cause {
			t.Errorf("expected only phase=%s cause=%s", tc.phase, tc.cause)
		}
	}
}
