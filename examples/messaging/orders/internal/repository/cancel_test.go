package repository_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func TestCancelOperationOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"unknown", repository.ErrUnknown, string(idempotency.OutcomeUnknown)},
		{"unknown_before_mismatch", errors.Join(repository.ErrUnknown, idempotency.ErrMismatch), string(idempotency.OutcomeUnknown)},
		{"commit_unknown_with_deadline", errors.Join(repository.ErrUnknown, postgres.ErrCommitUnknown, context.DeadlineExceeded), string(idempotency.OutcomeUnknown)},
		{"unresolved", idempotency.ErrUnresolved, string(idempotency.OutcomeUnknown)},
		{"mismatch", idempotency.ErrMismatch, string(idempotency.OutcomeMismatch)},
		{"forbidden", repository.ErrForbidden, string(idempotency.OutcomeDenied)},
		{"commit_aborted_wrapped_unavailable", errors.Join(repository.ErrUnavailable, postgres.ErrCommitAborted), string(idempotency.OutcomeAborted)},
		{"commit_aborted_with_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), string(idempotency.OutcomeAborted)},
		{"commit_aborted_with_canceled", errors.Join(postgres.ErrCommitAborted, context.Canceled), string(idempotency.OutcomeAborted)},
		{"deadline", context.DeadlineExceeded, "timeout"},
		{"canceled", context.Canceled, "canceled"},
		{"unavailable", repository.ErrUnavailable, "unavailable"},
		{"not_found", repository.ErrNotFound, "failed"},
		{"expired", repository.ErrExpired, "failed"},
		{"version_conflict", repository.ErrVersionConflict, "failed"},
		{"invalid_input", repository.ErrInvalidInput, "failed"},
		{"invariant", repository.ErrInvariant, "failed"},
		{"other", errors.New("other"), "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := repository.CancelOperationOutcome(tc.err); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
