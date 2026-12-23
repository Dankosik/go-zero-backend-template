package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestSubscriberConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("subscriber.yaml", &cfg); err != nil {
		t.Fatalf("subscriber.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "inventory" || cfg.Postgres.User != "inventory_worker" ||
		cfg.LogicalConsumer != "inventory.payment_outcome" || cfg.Durable != "INVENTORY_PAYMENT_OUTCOME" || cfg.Generation != "g1" {
		t.Fatalf("unexpected subscriber.yaml config: %+v", cfg)
	}
}

func TestExecuteReleasesStopOnConfigAndStartupErrors(t *testing.T) {
	t.Run("missing_config_calls_stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		var stderr bytes.Buffer
		code := execute(
			ctx,
			func() {
				stopped = true
				cancel()
			},
			nil,
			nil,
			filepath.Join(t.TempDir(), "missing.yaml"),
			0,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run on missing config")
				return nil
			},
			&stderr,
		)
		if code != 1 || !stopped || ctx.Err() == nil || !strings.Contains(stderr.String(), subscriber.ErrConfig.Error()) {
			t.Fatalf("missing config got code=%d stopped=%v ctxErr=%v stderr=%q", code, stopped, ctx.Err(), stderr.String())
		}
	})

	t.Run("extra_args_calls_stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		var stderr bytes.Buffer
		code := execute(
			ctx,
			func() {
				stopped = true
				cancel()
			},
			nil,
			nil,
			"subscriber.yaml",
			1,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run on extra args")
				return nil
			},
			&stderr,
		)
		if code != 1 || !stopped || !strings.Contains(stderr.String(), subscriber.ErrConfig.Error()) {
			t.Fatalf("extra args got code=%d stopped=%v stderr=%q", code, stopped, stderr.String())
		}
	})

	for _, tc := range []struct {
		name       string
		runErr     error
		wantReason string
	}{
		{"access_error", subscriber.ErrAccess, subscriber.ErrAccess.Error()},
		{"postgres_config_error", postgres.ErrConfig, subscriber.ErrConfig.Error()},
		{"jetstream_consumer_error", jetstream.ErrConsumer, jetstream.ErrConsumer.Error()},
		{"jetstream_unavailable", jetstream.ErrUnavailable, jetstream.ErrUnavailable.Error()},
		{"joined_unavailable_and_drain", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), jetstream.ErrUnavailable.Error()},
		{"jetstream_drain", jetstream.ErrDrain, jetstream.ErrDrain.Error()},
		{"unexpected_error", errors.New("boom"), "inventory_subscriber_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			stopped := false
			var stderr bytes.Buffer
			code := execute(
				ctx,
				func() {
					stopped = true
					cancel()
				},
				nil,
				nil,
				"subscriber.yaml",
				0,
				func(context.Context, Config) error { return tc.runErr },
				&stderr,
			)
			wantLine := "inventory subscriber failed " + tc.wantReason + "\n"
			if code != 1 || !stopped || ctx.Err() == nil || stderr.String() != wantLine {
				t.Fatalf("%s got code=%d stopped=%v ctxErr=%v stderr=%q want=%q", tc.name, code, stopped, ctx.Err(), stderr.String(), wantLine)
			}
		})
	}

	t.Run("canceled_run_waits_for_wrapup_and_stops", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		wrappedCalled := false
		var stderr bytes.Buffer
		code := execute(
			ctx,
			func() {
				stopped = true
				cancel()
			},
			nil,
			func() { wrappedCalled = true },
			"subscriber.yaml",
			0,
			func(context.Context, Config) error {
				cancel()
				return nil
			},
			&stderr,
		)
		if code != 0 || !stopped || !wrappedCalled || stderr.Len() != 0 {
			t.Fatalf("canceled run got code=%d stopped=%v wrapped=%v stderr=%q", code, stopped, wrappedCalled, stderr.String())
		}
	})

	t.Run("already_done_exits_cleanly_and_stops", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		close(done)
		stopped := false
		var stderr bytes.Buffer
		code := execute(
			ctx,
			func() {
				stopped = true
				cancel()
			},
			done,
			nil,
			"subscriber.yaml",
			0,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run when proc already done")
				return nil
			},
			&stderr,
		)
		if code != 0 || !stopped || stderr.Len() != 0 {
			t.Fatalf("already done got code=%d stopped=%v stderr=%q", code, stopped, stderr.String())
		}
	})
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	if err := run(t.Context(), Config{}); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("empty config = %v, want ErrConfig", err)
	}
	if err := run(t.Context(), Config{LogicalConsumer: "inv", Durable: "D", Generation: "g1"}); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing postgres config = %v, want postgres.ErrConfig", err)
	}
}
