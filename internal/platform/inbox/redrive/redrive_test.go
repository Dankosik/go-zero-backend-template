package redrive_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	inbox "example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
)

const (
	validDecisionID = "096e00ef-3021-4375-b7c1-bc218f39d078"
	validCaseID     = "086d5004-090e-4511-9c2a-a9030e6dd220"
	validAttemptID  = "0195f7c2-4f9e-7a10-9c2a-a9030e6dd221"
	nilUUID         = "00000000-0000-0000-0000-000000000000"
)

func baseApproval() redrive.Approval {
	return redrive.Approval{
		ID:       validDecisionID,
		Actor:    "operator",
		Consumer: "ledger",
		CaseID:   validCaseID,
		Action:   redrive.ActionRedrive,
		Reason:   "restored",
		Budget:   2,
	}
}

func TestApprovalValidActions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*redrive.Approval)
	}{
		{
			name: "inspect",
			modify: func(a *redrive.Approval) {
				a.Action = redrive.ActionInspect
				a.Budget = 0
			},
		},
		{
			name: "redrive_min_budget",
			modify: func(a *redrive.Approval) {
				a.Action = redrive.ActionRedrive
				a.Budget = 1
			},
		},
		{
			name: "redrive_multi_budget",
			modify: func(a *redrive.Approval) {
				a.Action = redrive.ActionRedrive
				a.Budget = 3
			},
		},
		{
			name: "reconcile",
			modify: func(a *redrive.Approval) {
				a.Action = redrive.ActionReconcile
				a.Budget = 0
				a.AttemptID = validAttemptID
			},
		},
		{
			name: "discard",
			modify: func(a *redrive.Approval) {
				a.Action = redrive.ActionDiscard
				a.Budget = 0
				a.Dependents = "audit-downstream"
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			approval := baseApproval()
			tc.modify(&approval)
			if err := approval.Validate(); err != nil {
				t.Fatalf("valid %s approval rejected: %v", tc.name, err)
			}
		})
	}
}

func TestApprovalRequired(t *testing.T) {
	for name, modify := range map[string]func(*redrive.Approval){
		"missing":                   func(a *redrive.Approval) { *a = redrive.Approval{} },
		"id_nil_uuid":               func(a *redrive.Approval) { a.ID = nilUUID },
		"id_invalid":                func(a *redrive.Approval) { a.ID = "not-a-uuid" },
		"id_uppercase":              func(a *redrive.Approval) { a.ID = "096E00EF-3021-4375-B7C1-BC218F39D078" },
		"case_nil_uuid":             func(a *redrive.Approval) { a.CaseID = nilUUID },
		"case_invalid":              func(a *redrive.Approval) { a.CaseID = "*" },
		"actor_blank":               func(a *redrive.Approval) { a.Actor = " " },
		"consumer_empty":            func(a *redrive.Approval) { a.Consumer = "" },
		"consumer_blank":            func(a *redrive.Approval) { a.Consumer = "\t " },
		"reason_empty":              func(a *redrive.Approval) { a.Reason = "" },
		"reason_blank":              func(a *redrive.Approval) { a.Reason = " \n" },
		"unknown_action":            func(a *redrive.Approval) { a.Action = "reopen" },
		"redrive_zero_budget":       func(a *redrive.Approval) { a.Budget = 0 },
		"redrive_negative_budget":   func(a *redrive.Approval) { a.Budget = -1 },
		"redrive_with_attempt":      func(a *redrive.Approval) { a.AttemptID = validAttemptID },
		"redrive_with_dependents":   func(a *redrive.Approval) { a.Dependents = "audit" },
		"inspect_positive_budget":   func(a *redrive.Approval) { a.Action, a.Budget = redrive.ActionInspect, 1 },
		"inspect_negative_budget":   func(a *redrive.Approval) { a.Action, a.Budget = redrive.ActionInspect, -1 },
		"inspect_with_attempt":      func(a *redrive.Approval) { a.Action, a.Budget, a.AttemptID = redrive.ActionInspect, 0, validAttemptID },
		"inspect_with_dependents":   func(a *redrive.Approval) { a.Action, a.Budget, a.Dependents = redrive.ActionInspect, 0, "audit" },
		"reconcile_missing_attempt": func(a *redrive.Approval) { a.Action, a.Budget = redrive.ActionReconcile, 0 },
		"reconcile_nil_attempt":     func(a *redrive.Approval) { a.Action, a.Budget, a.AttemptID = redrive.ActionReconcile, 0, nilUUID },
		"reconcile_invalid_attempt": func(a *redrive.Approval) { a.Action, a.Budget, a.AttemptID = redrive.ActionReconcile, 0, "not-a-uuid" },
		"reconcile_nonzero_budget": func(a *redrive.Approval) {
			a.Action, a.Budget, a.AttemptID = redrive.ActionReconcile, 1, validAttemptID
		},
		"reconcile_with_dependents": func(a *redrive.Approval) {
			a.Action, a.Budget, a.AttemptID, a.Dependents = redrive.ActionReconcile, 0, validAttemptID, "audit"
		},
		"discard_empty_dependents": func(a *redrive.Approval) { a.Action, a.Budget = redrive.ActionDiscard, 0 },
		"discard_blank_dependents": func(a *redrive.Approval) { a.Action, a.Budget, a.Dependents = redrive.ActionDiscard, 0, "  " },
		"discard_nonzero_budget":   func(a *redrive.Approval) { a.Action, a.Budget, a.Dependents = redrive.ActionDiscard, 1, "audit" },
		"discard_with_attempt": func(a *redrive.Approval) {
			a.Action, a.Budget, a.AttemptID, a.Dependents = redrive.ActionDiscard, 0, validAttemptID, "audit"
		},
	} {
		t.Run(name, func(t *testing.T) {
			approval := baseApproval()
			modify(&approval)
			if err := approval.Validate(); !errors.Is(err, redrive.ErrDenied) {
				t.Fatalf("invalid authorization %s: %v", name, err)
			}
		})
	}
}

func TestRunPreconditions(t *testing.T) {
	noopApply := func(context.Context, pgx.Tx, inbox.Delivery) error { return nil }
	noopMatch := func(context.Context, pgx.Tx, inbox.Delivery) (bool, error) { return true, nil }

	reconcileApproval := baseApproval()
	reconcileApproval.Action = redrive.ActionReconcile
	reconcileApproval.Budget = 0
	reconcileApproval.AttemptID = validAttemptID

	inspectApproval := baseApproval()
	inspectApproval.Action = redrive.ActionInspect
	inspectApproval.Budget = 0

	for _, tc := range []struct {
		name     string
		pool     *pgxpool.Pool
		approval redrive.Approval
		handler  redrive.Handler
		want     error
	}{
		{
			name:     "invalid_approval_denied",
			pool:     &pgxpool.Pool{},
			approval: redrive.Approval{},
			handler:  redrive.Handler{Apply: noopApply, Match: noopMatch},
			want:     redrive.ErrDenied,
		},
		{
			name:     "nil_pool_unavailable_redrive",
			pool:     nil,
			approval: baseApproval(),
			handler:  redrive.Handler{Apply: noopApply, Match: noopMatch},
			want:     redrive.ErrUnavailable,
		},
		{
			name:     "nil_pool_unavailable_inspect",
			pool:     nil,
			approval: inspectApproval,
			handler:  redrive.Handler{},
			want:     redrive.ErrUnavailable,
		},
		{
			name:     "redrive_missing_apply",
			pool:     &pgxpool.Pool{},
			approval: baseApproval(),
			handler:  redrive.Handler{Match: noopMatch},
			want:     redrive.ErrUnavailable,
		},
		{
			name:     "redrive_missing_match",
			pool:     &pgxpool.Pool{},
			approval: baseApproval(),
			handler:  redrive.Handler{Apply: noopApply},
			want:     redrive.ErrUnavailable,
		},
		{
			name:     "reconcile_missing_match",
			pool:     &pgxpool.Pool{},
			approval: reconcileApproval,
			handler:  redrive.Handler{Apply: noopApply},
			want:     redrive.ErrUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := redrive.Run(t.Context(), tc.pool, tc.approval, tc.handler); !errors.Is(err, tc.want) {
				t.Fatalf("Run(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}
