package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/peer"
)

func TestFailureCauseRedactsAndMaps(t *testing.T) {
	secret := errors.New("secret-dsn-or-key-detail")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errConfig, "configuration_invalid"},
		{errPostgres, "postgres_startup_failed"},
		{errStartup, "rpc_startup_failed"},
		{peer.ErrListen, peer.ErrListen.Error()},
		{errors.Join(peer.ErrServe, peer.ErrDrainTimeout), "rpc_drain_timeout"},
		{peer.ErrServe, peer.ErrServe.Error()},
		{context.Canceled, "startup_canceled"},
		{context.DeadlineExceeded, "startup_timeout"},
		{errors.Join(errPostgres, context.Canceled), "startup_canceled"},
		{errors.Join(errPostgres, context.DeadlineExceeded), "startup_timeout"},
		{errors.Join(errStartup, context.Canceled), "startup_canceled"},
		{errors.Join(errStartup, context.DeadlineExceeded), "startup_timeout"},
		{secret, "unexpected_error"},
	} {
		got := failureCause(errors.Join(tc.err, secret))
		if got != tc.want || strings.Contains(got, secret.Error()) {
			t.Fatalf("failureCause(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}

	missing := filepath.Join(t.TempDir(), "absent-secret-path.yaml")
	err := run(missing)
	if !errors.Is(err, errConfig) || failureCause(err) != "configuration_invalid" || strings.Contains(err.Error(), missing) {
		t.Fatalf("run(missing) = %v, want redacted errConfig", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runWithContext(canceled, "source.yaml"); !errors.Is(err, errPostgres) || !errors.Is(err, context.Canceled) || failureCause(err) != "startup_canceled" {
		t.Fatalf("runWithContext(canceled) = %v (cause=%q), want errPostgres + context.Canceled -> startup_canceled", err, failureCause(err))
	}

	expired, stopExpired := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer stopExpired()
	if err := runWithContext(expired, "source.yaml"); !errors.Is(err, errPostgres) || !errors.Is(err, context.DeadlineExceeded) || failureCause(err) != "startup_timeout" {
		t.Fatalf("runWithContext(expired) = %v (cause=%q), want errPostgres + context.DeadlineExceeded -> startup_timeout", err, failureCause(err))
	}
}

func TestParseConfigFlag(t *testing.T) {
	if got, err := parseConfigFlag(nil); err != nil || got != defaultConfigFile {
		t.Fatalf("parseConfigFlag(nil) = (%q, %v), want %q", got, err, defaultConfigFile)
	}
	if got, err := parseConfigFlag([]string{"-f", "source.yaml"}); err != nil || got != "source.yaml" {
		t.Fatalf("parseConfigFlag(-f source.yaml) = (%q, %v), want source.yaml", got, err)
	}
	for _, args := range [][]string{
		{"-f", ""},
		{"-f", "   "},
		{"-f", "a.yaml", "-f", "b.yaml"},
		{"-f", "source.yaml", "extra"},
		{"-unknown"},
	} {
		if _, err := parseConfigFlag(args); !errors.Is(err, errConfig) {
			t.Fatalf("parseConfigFlag(%v) = %v, want errConfig", args, err)
		}
	}
}
