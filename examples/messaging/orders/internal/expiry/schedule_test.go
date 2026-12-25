package expiry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
)

type panicTx struct {
	pgx.Tx
	queried bool
}

func (p *panicTx) QueryRow(context.Context, string, ...any) pgx.Row {
	p.queried = true
	panic("unexpected QueryRow on invalid input")
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, err := range []error{expiry.ErrSchedule, expiry.ErrChange} {
		re, ok := err.(jobs.ReasonError) //nolint:errorlint // direct assertion matches jobs.directSafeReason contract
		if !ok || re.JobReason() == "" || re.JobReason() != err.Error() {
			t.Fatalf("error %v does not satisfy jobs.ReasonError cleanly", err)
		}
	}
}

func TestScheduleAndExtendFailClosed(t *testing.T) {
	now := time.Now().UTC()
	valid := expiry.DraftExpiryCheck{TenantID: "t1", DraftID: "d1", Revision: 1}
	client, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}

	if err := expiry.Schedule(t.Context(), nil, client, valid, now); !errors.Is(err, expiry.ErrSchedule) {
		t.Fatalf("Schedule(nil tx) = %v, want ErrSchedule", err)
	}
	tx := &panicTx{}
	if err := expiry.Schedule(t.Context(), tx, nil, valid, now); !errors.Is(err, expiry.ErrSchedule) {
		t.Fatalf("Schedule(nil client) = %v, want ErrSchedule", err)
	}
	if tx.queried {
		t.Fatal("Schedule queried tx with nil client")
	}

	for _, tc := range []struct {
		name     string
		tx       pgx.Tx
		client   bool
		check    expiry.DraftExpiryCheck
		deadline time.Time
	}{
		{"nil_tx", nil, true, valid, now},
		{"nil_client", &panicTx{}, false, valid, now},
		{"empty_tenant", &panicTx{}, true, expiry.DraftExpiryCheck{DraftID: "d1", Revision: 1}, now},
		{"empty_draft", &panicTx{}, true, expiry.DraftExpiryCheck{TenantID: "t1", Revision: 1}, now},
		{"zero_revision", &panicTx{}, true, expiry.DraftExpiryCheck{TenantID: "t1", DraftID: "d1", Revision: 0}, now},
		{"zero_deadline", &panicTx{}, true, valid, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := client
			if !tc.client {
				c = nil
			}
			if err := expiry.Extend(t.Context(), tc.tx, c, tc.check, tc.deadline); !errors.Is(err, expiry.ErrChange) {
				t.Fatalf("Extend(%s) = %v, want ErrChange", tc.name, err)
			}
			if p, ok := tc.tx.(*panicTx); ok && p.queried {
				t.Fatalf("Extend(%s) ran UPDATE before validating inputs", tc.name)
			}
		})
	}
}
