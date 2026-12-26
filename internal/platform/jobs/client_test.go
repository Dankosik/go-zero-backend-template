package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/worker"
)

type args struct{}

func (args) Kind() string { return "test_work_v1" }

type otherArgs struct{}

func (otherArgs) Kind() string { return "test_other_work_v1" }

type argsWithAlias struct{}

func (argsWithAlias) Kind() string          { return "test_alias_v2" }
func (argsWithAlias) KindAliases() []string { return []string{"test_work_v1"} }

type argsWithDupAlias struct{}

func (argsWithDupAlias) Kind() string          { return "test_dup_alias_v1" }
func (argsWithDupAlias) KindAliases() []string { return []string{"same_alias", "same_alias"} }

type argsWithHooks struct{}

func (argsWithHooks) Kind() string            { return "test_hooks_v1" }
func (argsWithHooks) Hooks() []rivertype.Hook { return nil }

type argsWithPlugins struct{}

func (argsWithPlugins) Kind() string                { return "test_plugins_v1" }
func (argsWithPlugins) Plugins() []rivertype.Plugin { return nil }

type nilReceiverWorker struct {
	river.WorkerDefaults[args]
}

func (*nilReceiverWorker) Work(context.Context, *river.Job[args]) error { return nil }

func assertRegistryPassedToStartup(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, jobs.ErrRegistry) || errors.Is(err, jobs.ErrUnknownKind) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		jobs.StartupReason(err) != "job_startup_failed" {
		t.Fatalf("Run got %v (reason=%q), want startup failure after registry validation", err, jobs.StartupReason(err))
	}
}

func TestWorkerRefusesEmptyRegistryAndEarlyStop(t *testing.T) {
	pool := postgrestest.ClosedPool(t)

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
	for _, tc := range []struct {
		name            string
		softStop, drain time.Duration
		valid           bool
	}{
		{"equal_budget", 3 * time.Second, 3 * time.Second, false},
		{"drain_less_than_soft_stop", 3 * time.Second, 2 * time.Second, false},
		{"negative_soft_stop", -time.Second, 2 * time.Second, false},
		{"zero_soft_stop_with_drain", 0, time.Second, false},
		{"soft_stop_with_zero_drain", time.Second, 0, false},
		{"custom_valid_budget", 100 * time.Millisecond, 300 * time.Millisecond, true},
		{"zero_resets_to_defaults", 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			r.SetStopBudget(tc.softStop, tc.drain)
			err := jobs.Run(t.Context(), pool, r)
			if tc.valid {
				assertRegistryPassedToStartup(t, err)
				return
			}
			if !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("SetStopBudget(%v, %v) returned %v, want ErrRegistry", tc.softStop, tc.drain, err)
			}
		})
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

func TestWorkerRejectsUnsupportedExtensionsAndNilWorkers(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	t.Run("job_args_with_hooks", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithHooks]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("JobArgsWithHooks returned %v, want ErrRegistry", err)
		}
	})
	t.Run("job_args_with_plugins", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithPlugins]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("JobArgsWithPlugins returned %v, want ErrRegistry", err)
		}
	})
	t.Run("maintenance_job_args_with_hooks", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.RegisterMaintenance[argsWithHooks](r)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("maintenance JobArgsWithHooks returned %v, want ErrRegistry", err)
		}
	})
	t.Run("untyped_nil_worker", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register[args](r, "default", 1, nil)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("untyped nil worker returned %v, want ErrRegistry", err)
		}
	})
	t.Run("typed_nil_worker", func(t *testing.T) {
		r := jobs.NewRegistry()
		var w *nilReceiverWorker
		jobs.Register(r, "default", 1, w)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("typed nil worker returned %v, want ErrRegistry", err)
		}
	})
}

func TestPeriodicRegistration(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name      string
		configure func(*jobs.Registry)
		valid     bool
	}{
		{"consumer", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Minute)
		}, true},
		{"other_leader", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "remote", time.Minute)
			jobs.RegisterMaintenance[otherArgs](r)
		}, true},
		{"duplicate_schedule", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Minute)
			jobs.RegisterPeriodic[args](r, "work", time.Hour)
		}, false},
		{"unknown_kind", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "work", time.Minute)
		}, false},
		{"invalid_interval", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", 0)
		}, false},
		{"wrong_queue", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "remote", time.Minute)
		}, false},
		{"stub_on_polled_queue", func(r *jobs.Registry) {
			jobs.RegisterMaintenance[otherArgs](r)
			jobs.RegisterPeriodic[otherArgs](r, "work", time.Minute)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r jobs.Registry
			jobs.Register(&r, "work", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			tc.configure(&r)
			err := jobs.Run(t.Context(), pool, &r)
			if tc.valid {
				assertRegistryPassedToStartup(t, err)
			} else if !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run = %v, want ErrRegistry", err)
			}
		})
	}
}

func TestRegistryZeroValueValidationAndReuse(t *testing.T) {
	pool := postgrestest.ClosedPool(t)

	t.Run("zero_value_registry_reusable_across_runs", func(t *testing.T) {
		var r jobs.Registry
		jobs.Register(&r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		for range 2 {
			assertRegistryPassedToStartup(t, jobs.Run(t.Context(), pool, &r))
		}
	})

	t.Run("nil_registry_calls_are_safe", func(t *testing.T) {
		var r *jobs.Registry
		r.SetStopBudget(time.Second, 2*time.Second)
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.RegisterMaintenance[args](r)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil registry Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_kind_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate kind Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_alias_across_kinds_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithAlias]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate alias across kinds Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_alias_within_kind_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.RegisterMaintenance[argsWithDupAlias](r)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate alias within kind Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("conflicting_queue_max_workers_rejected", func(t *testing.T) {
		matching := jobs.NewRegistry()
		jobs.Register(matching, "default", 2, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(matching, "default", 2, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		assertRegistryPassedToStartup(t, jobs.Run(t.Context(), pool, matching))

		conflicting := jobs.NewRegistry()
		jobs.Register(conflicting, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(conflicting, "default", 2, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, conflicting); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting queue maxWorkers Run got %v, want ErrRegistry", err)
		}
	})
}

func TestWorkerAccessNeedsPool(t *testing.T) {
	if err := jobs.CheckWorkerAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("nil worker pool returned %v", err)
	}
}

func TestStartupReasonDistinguishesInterruptionsFromDependencyFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"config", jobs.ErrConfig, "worker_config_invalid"},
		{"worker_config", worker.ErrConfig, "worker_config_invalid"},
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
