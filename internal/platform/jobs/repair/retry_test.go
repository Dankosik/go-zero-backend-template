package repair_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
)

type unusedTx struct {
	pgx.Tx
}

func TestRetryTxRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	client, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	valid := jobrepair.Target{ID: 7, Kind: "mail_send_v1", Queue: "mail", Attempt: 1}
	tx := unusedTx{}

	cases := []struct {
		name   string
		ctx    context.Context
		tx     pgx.Tx
		client *river.Client[pgx.Tx]
		target jobrepair.Target
	}{
		{name: "nil_context", ctx: nil, tx: tx, client: client, target: valid},
		{name: "nil_tx", ctx: t.Context(), tx: nil, client: client, target: valid},
		{name: "nil_client", ctx: t.Context(), tx: tx, client: nil, target: valid},
		{name: "zero_id", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 0, Kind: "k", Queue: "q", Attempt: 0}},
		{name: "negative_id", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: -1, Kind: "k", Queue: "q", Attempt: 0}},
		{name: "empty_kind", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 7, Kind: "", Queue: "q", Attempt: 0}},
		{name: "blank_kind", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 7, Kind: "   ", Queue: "q", Attempt: 0}},
		{name: "empty_queue", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 7, Kind: "k", Queue: "", Attempt: 0}},
		{name: "blank_queue", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 7, Kind: "k", Queue: "\t", Attempt: 0}},
		{name: "negative_attempt", ctx: t.Context(), tx: tx, client: client, target: jobrepair.Target{ID: 7, Kind: "k", Queue: "q", Attempt: -1}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := jobrepair.RetryTx(tc.ctx, tc.tx, tc.client, tc.target)
			if !errors.Is(err, jobrepair.ErrInvalid) || got != nil {
				t.Fatalf("RetryTx(%s) = (%v, %v), want (nil, ErrInvalid)", tc.name, got, err)
			}
		})
	}
}
