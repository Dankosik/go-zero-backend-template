package repaircmd_test

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/internal/repaircmd"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/recovery"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c repaircmd.Config
	if err := recovery.Load("../../etc/orders-repair.yaml", &c); err != nil {
		t.Fatalf("load orders-repair.yaml: %v", err)
	}
	if c.Postgres.Database != "orders" || c.Operator != "dispatch" || c.ApprovalFile == "" {
		t.Fatalf("unexpected orders-repair.yaml values: %+v", c)
	}
}

type panicTx struct {
	pgx.Tx
	queried bool
}

func (p *panicTx) QueryRow(context.Context, string, ...any) pgx.Row {
	p.queried = true
	panic("unexpected QueryRow on invalid repair approval")
}

func validApproval() repaircmd.Approval {
	return repaircmd.Approval{
		ID:               uuid.NewV7().String(),
		JobID:            7,
		EventID:          uuid.NewV7().String(),
		State:            "discarded",
		Attempt:          1,
		Actor:            "operator",
		Action:           "retry",
		Reason:           "confirmed missing",
		DependentOutcome: "subscriber pending",
	}
}

func TestRecordRejectsNilTxAndInvalidApprovalBeforeQuery(t *testing.T) {
	if err := repaircmd.Record(t.Context(), nil, validApproval(), repair.Evidence{}); !errors.Is(err, repair.ErrIneligible) {
		t.Fatalf("Record(nil tx) = %v, want ErrIneligible", err)
	}

	cases := []struct {
		name   string
		mutate func(*repaircmd.Approval)
	}{
		{"invalid_id", func(a *repaircmd.Approval) { a.ID = "not-a-uuid" }},
		{"non_positive_job_id", func(a *repaircmd.Approval) { a.JobID = 0 }},
		{"empty_event_id", func(a *repaircmd.Approval) { a.EventID = "" }},
		{"negative_attempt", func(a *repaircmd.Approval) { a.Attempt = -1 }},
		{"invalid_state", func(a *repaircmd.Approval) { a.State = "running" }},
		{"blank_actor", func(a *repaircmd.Approval) { a.Actor = "   " }},
		{"blank_reason", func(a *repaircmd.Approval) { a.Reason = "" }},
		{"unknown_action", func(a *repaircmd.Approval) { a.Action = "cancel" }},
		{"retry_missing_dependent_outcome", func(a *repaircmd.Approval) { a.Action, a.DependentOutcome = "retry", "  " }},
		{"dispose_missing_dependent_outcome", func(a *repaircmd.Approval) { a.Action, a.DependentOutcome = "dispose", "" }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := validApproval()
			tc.mutate(&a)
			tx := &panicTx{}
			if err := repaircmd.Record(t.Context(), tx, a, repair.Evidence{}); !errors.Is(err, repair.ErrIneligible) {
				t.Fatalf("Record(%s) = %v, want ErrIneligible", tc.name, err)
			}
			if tx.queried {
				t.Fatalf("Record(%s) queried database before validating approval", tc.name)
			}
		})
	}
}
