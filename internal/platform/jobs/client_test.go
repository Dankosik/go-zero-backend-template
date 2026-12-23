package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
)

type args struct{}

func (args) Kind() string { return "test_work_v1" }

func TestProducerOnlyParticipatesInCallerTransaction(t *testing.T) {
	client, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Insert(t.Context(), args{}, nil); err == nil {
		t.Fatal("insert outside the caller transaction succeeded")
	}
	if err := client.Start(t.Context()); err == nil {
		t.Fatal("producer admitted as a worker")
	}
}

func TestWorkerRefusesEmptyRegistryAndEarlyStop(t *testing.T) {
	registry := jobs.NewRegistry()
	if err := jobs.Run(t.Context(), nil, registry); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty registry returned %v", err)
	}
	maintenance := jobs.NewRegistry()
	jobs.RegisterMaintenance[args](maintenance)
	if err := jobs.Run(t.Context(), nil, maintenance); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("registry without an executable queue returned %v", err)
	}
	jobs.Register(registry, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error {
		t.Error("work admitted during stop")
		return nil
	}))
	invalid := jobs.NewRegistry()
	jobs.Register(invalid, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
	invalid.SetStopBudget(3*time.Second, 3*time.Second)
	if err := jobs.Run(t.Context(), nil, invalid); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("invalid stop budget returned %v", err)
	}
	invalid.SetStopBudget(-time.Second, 2*time.Second)
	if err := jobs.Run(t.Context(), nil, invalid); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("negative stop budget returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := jobs.Run(ctx, nil, registry); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled start returned %v", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := jobs.Run(expired, nil, registry); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired start returned %v", err)
	}
}

func TestStartupReasonDistinguishesInterruptionsFromDependencyFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"config", jobs.ErrConfig, "worker_config_invalid"},
		{"registry", jobs.ErrRegistry, "job_registry_invalid"},
		{"unknown_kind", jobs.ErrUnknownKind, "job_kind_unregistered, restore a worker with compatible job decoders before retrying"},
		{"access", jobs.ErrAccess, "job_access_check_failed"},
		{"drain_timeout", jobs.ErrDrainTimeout, "job_drain_timeout"},
		{"canceled", context.Canceled, "startup_canceled"},
		{"deadline", context.DeadlineExceeded, "startup_timeout"},
		{"unknown", errors.New("raw sql secret"), "job_startup_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := jobs.StartupReason(tc.err); got != tc.want {
				t.Fatalf("StartupReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
