package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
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
		{svc.ErrDependencyUnavailable, "startup", "postgres_unavailable"},
		{svc.ErrDependencyTimeout, "startup", "postgres_timeout"},
		{context.Canceled, "startup", "startup_canceled"},
		{errors.Join(svc.ErrDependencyTimeout, context.DeadlineExceeded), "startup", "startup_timeout"},
		{web.ErrServe, "serve", "serve_failed"},
		{private, "lifecycle", "unexpected_error"},
	} {
		phase, cause := app.Failure(errors.Join(tc.err, private))
		if phase != tc.phase || cause != tc.cause {
			t.Errorf("expected only phase=%s cause=%s", tc.phase, tc.cause)
		}
	}
}
