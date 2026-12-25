package app

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestErrorOutcomeClassification(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want local.OperationOutcome
	}{
		{"commit_unknown", postgres.ErrCommitUnknown, local.OutcomeUnknown},
		{"idempotency_unresolved", idempotency.ErrUnresolved, local.OutcomeUnknown},
		{"idempotency_mismatch", idempotency.ErrMismatch, local.OutcomeMismatch},
		{"forbidden", svc.ErrForbidden, local.OutcomeDenied},
		{"dependency_timeout", svc.ErrDependencyTimeout, local.OutcomeTimeout},
		{"deadline_exceeded", context.DeadlineExceeded, local.OutcomeTimeout},
		{"canceled", context.Canceled, local.OutcomeCanceled},
		{"dependency_unavailable", svc.ErrDependencyUnavailable, local.OutcomeUnavailable},
		{"postgres_target", postgres.ErrTarget, local.OutcomeUnavailable},
		{"invalid_aborted", svc.ErrInvalid, local.OutcomeAborted},
		{"unknown_error_aborted", errors.New("unexpected"), local.OutcomeAborted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := errorOutcome(tc.err); got != tc.want {
				t.Fatalf("errorOutcome(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
