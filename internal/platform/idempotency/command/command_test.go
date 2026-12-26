package command_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestErrorOutcome(t *testing.T) {
	if got := command.ErrorOutcome(nil, nil); got != "" {
		t.Fatalf("no error classified as %q", got)
	}
	denied := errors.New("access denied")
	for _, tc := range []struct {
		err  error
		want idempotency.Outcome
	}{
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "unknown"},
		{errors.Join(postgres.ErrCommitAborted, context.Canceled), "aborted"},
		{errors.Join(errors.New("replay refused"), denied), "denied"},
		{idempotency.ErrUnresolved, "unknown"},
		{idempotency.ErrMismatch, "mismatch"},
		{idempotency.ErrInProgress, "in_progress"},
		{context.DeadlineExceeded, ""},
	} {
		if got := command.ErrorOutcome(tc.err, denied); got != tc.want {
			t.Errorf("outcome for %v = %q, want %q", tc.err, got, tc.want)
		}
	}
}
