package repository_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestCancelGuardsFailClosed(t *testing.T) {
	valid := repository.CancelRequest{
		TenantID:    "10000000-0000-4000-8000-0000000000ab",
		PrincipalID: "20000000-0000-4000-8000-0000000000cd",
		Key:         "30000000-0000-4000-8000-0000000000ef",
		Intent: repository.CancelIntent{
			DraftID:          "40000000-0000-4000-8000-0000000000ab",
			ExpectedRevision: 1,
		},
		CanOrder: func(uuid.UUID) bool { return true },
	}
	var store repository.Store
	for _, tc := range []struct {
		name string
		edit func(*repository.CancelRequest)
		want error
	}{
		{"nil_can_order", func(r *repository.CancelRequest) { r.CanOrder = nil }, repository.ErrForbidden},
		{"nil_tenant", func(r *repository.CancelRequest) { r.TenantID = uuid.Nil.String() }, repository.ErrForbidden},
		{"noncanonical_tenant", func(r *repository.CancelRequest) { r.TenantID = strings.ToUpper(r.TenantID) }, repository.ErrForbidden},
		{"nil_principal", func(r *repository.CancelRequest) { r.PrincipalID = "" }, repository.ErrForbidden},
		{"noncanonical_principal", func(r *repository.CancelRequest) { r.PrincipalID = strings.ToUpper(r.PrincipalID) }, repository.ErrForbidden},
		{"nil_key", func(r *repository.CancelRequest) { r.Key = uuid.Nil.String() }, repository.ErrInvalidInput},
		{"noncanonical_key", func(r *repository.CancelRequest) { r.Key = strings.ToUpper(r.Key) }, repository.ErrInvalidInput},
		{"nil_draft_id", func(r *repository.CancelRequest) { r.Intent.DraftID = uuid.Nil.String() }, repository.ErrInvalidInput},
		{"noncanonical_draft_id", func(r *repository.CancelRequest) { r.Intent.DraftID = strings.ToUpper(r.Intent.DraftID) }, repository.ErrInvalidInput},
		{"zero_revision", func(r *repository.CancelRequest) { r.Intent.ExpectedRevision = 0 }, repository.ErrInvalidInput},
		{"negative_revision", func(r *repository.CancelRequest) { r.Intent.ExpectedRevision = -1 }, repository.ErrInvalidInput},
		{"max_int64_revision", func(r *repository.CancelRequest) { r.Intent.ExpectedRevision = math.MaxInt64 }, repository.ErrInvalidInput},
		{"nil_pool", func(*repository.CancelRequest) {}, repository.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := valid
			tc.edit(&req)
			got, outcome, err := store.Cancel(t.Context(), req)
			if !errors.Is(err, tc.want) || got != (repository.CancelResponse{}) || outcome != "" {
				t.Fatalf("got (%+v, %q, %v), want %v", got, outcome, err, tc.want)
			}
		})
	}
}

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

func TestCancelIntentAndScope(t *testing.T) {
	const draftID = "40000000-0000-4000-8000-0000000000ab"
	for _, tc := range []struct {
		name   string
		intent repository.CancelIntent
		want   bool
	}{
		{"valid_min", repository.CancelIntent{DraftID: draftID, ExpectedRevision: 1}, true},
		{"valid_max_minus_one", repository.CancelIntent{DraftID: draftID, ExpectedRevision: math.MaxInt64 - 1}, true},
		{"zero_revision", repository.CancelIntent{DraftID: draftID, ExpectedRevision: 0}, false},
		{"negative_revision", repository.CancelIntent{DraftID: draftID, ExpectedRevision: -1}, false},
		{"max_int64_revision", repository.CancelIntent{DraftID: draftID, ExpectedRevision: math.MaxInt64}, false},
		{"nil_draft_id", repository.CancelIntent{DraftID: uuid.Nil.String(), ExpectedRevision: 1}, false},
		{"noncanonical_draft_id", repository.CancelIntent{DraftID: strings.ToUpper(draftID), ExpectedRevision: 1}, false},
		{"empty_draft_id", repository.CancelIntent{DraftID: "", ExpectedRevision: 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.intent.Valid(); got != tc.want {
				t.Fatalf("Valid() = %v, want %v", got, tc.want)
			}
		})
	}
	req := repository.CancelRequest{
		TenantID:    "10000000-0000-4000-8000-0000000000ab",
		PrincipalID: "20000000-0000-4000-8000-0000000000cd",
		Key:         "30000000-0000-4000-8000-0000000000ef",
	}
	wantScope := idempotency.Scope{
		TenantID:    req.TenantID,
		PrincipalID: req.PrincipalID,
		Operation:   repository.CancelOperation,
		Key:         req.Key,
	}
	if got := req.Scope(); got != wantScope {
		t.Fatalf("Scope() = %+v, want %+v", got, wantScope)
	}
}
