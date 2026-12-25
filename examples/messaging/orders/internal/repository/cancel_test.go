package repository_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestCancelOperationOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want local.OperationOutcome
	}{
		{"unknown", repository.ErrUnknown, local.OutcomeUnknown},
		{"commit_unknown_with_deadline", errors.Join(repository.ErrUnknown, postgres.ErrCommitUnknown, context.DeadlineExceeded), local.OutcomeUnknown},
		{"unresolved", idempotency.ErrUnresolved, local.OutcomeUnknown},
		{"mismatch", idempotency.ErrMismatch, local.OutcomeMismatch},
		{"forbidden", repository.ErrForbidden, local.OutcomeDenied},
		{"commit_aborted_wrapped_unavailable", errors.Join(repository.ErrUnavailable, postgres.ErrCommitAborted), local.OutcomeAborted},
		{"commit_aborted_with_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), local.OutcomeAborted},
		{"commit_aborted_with_canceled", errors.Join(postgres.ErrCommitAborted, context.Canceled), local.OutcomeAborted},
		{"deadline", context.DeadlineExceeded, local.OutcomeTimeout},
		{"canceled", context.Canceled, local.OutcomeCanceled},
		{"unavailable", repository.ErrUnavailable, local.OutcomeUnavailable},
		{"not_found", repository.ErrNotFound, local.OutcomeFailed},
		{"expired", repository.ErrExpired, local.OutcomeFailed},
		{"version_conflict", repository.ErrVersionConflict, local.OutcomeFailed},
		{"invalid_input", repository.ErrInvalidInput, local.OutcomeFailed},
		{"invariant", repository.ErrInvariant, local.OutcomeFailed},
		{"other", errors.New("other"), local.OutcomeFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := repository.CancelOperationOutcome(tc.err)
			if got != tc.want || !local.ValidOperationOutcome(got) {
				t.Fatalf("got %q (valid=%v), want %q", got, local.ValidOperationOutcome(got), tc.want)
			}
		})
	}
}
