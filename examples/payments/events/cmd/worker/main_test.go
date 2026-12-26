package main

import (
	"errors"
	"testing"

	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	t.Parallel()
	var c payworker.WorkerConfig
	if err := local.Load("worker.yaml", &c); err != nil {
		t.Fatalf("load worker.yaml: %v", err)
	}
	if c.Postgres.Database != "payments" || c.MaxWorkers != 2 {
		t.Fatalf("unexpected worker.yaml values: %+v", c)
	}
}

func TestWorkerCommandValidatesMaxWorkers(t *testing.T) {
	t.Parallel()
	command := payworker.WorkerCommand("worker.yaml", jobregistry.PaymentWorker)
	for _, bad := range []int{-1, 11} {
		if err := command.Run(t.Context(), nil, payworker.WorkerConfig{MaxWorkers: bad}); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("MaxWorkers=%d got %v, want jobs.ErrConfig", bad, err)
		}
	}
	if err := command.Run(t.Context(), nil, payworker.WorkerConfig{MaxWorkers: 2}); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("valid config with nil pool got %v, want jobs.ErrAccess", err)
	}
}
