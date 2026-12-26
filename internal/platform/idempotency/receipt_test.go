package idempotency

import (
	"context"
	"encoding/json/jsontext"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"example.com/backend/internal/platform/runtime/oteltest"
)

func TestJSONValueEncodesRawJSONAndNull(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		in   jsontext.Value
		want string
	}{
		{"object", jsontext.Value(`{"quantity":1}`), `{"quantity":1}`},
		{"string", jsontext.Value(`"accepted"`), `"accepted"`},
		{"json_null", jsontext.Value(`null`), `null`},
		{"empty_non_nil", jsontext.Value{}, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := pgtype.NewMap()
			encoded, err := m.Encode(0, pgtype.TextFormatCode, tc.in, []byte{})
			if err != nil {
				t.Fatalf("Encode(%q) returned error: %v", string(tc.in), err)
			}
			if encoded == nil {
				t.Fatalf("Encode(%q) returned SQL NULL", string(tc.in))
			}
			if strings.HasPrefix(string(encoded), `\x`) {
				t.Fatalf("Encode(%q) produced hex bytea %q", string(tc.in), string(encoded))
			}
			if string(encoded) != tc.want {
				t.Fatalf("Encode(%q) = %q, want %q", string(tc.in), string(encoded), tc.want)
			}
		})
	}

	t.Run("nil_preserves_sql_null", func(t *testing.T) {
		t.Parallel()
		m := pgtype.NewMap()
		var raw jsontext.Value
		encoded, err := m.Encode(0, pgtype.TextFormatCode, raw, []byte{})
		if err != nil {
			t.Fatalf("Encode(nil) returned error: %v", err)
		}
		if encoded != nil {
			t.Fatalf("Encode(nil) = %q, want SQL NULL (nil)", string(encoded))
		}
	})
}

type stubInsertTx struct {
	pgx.Tx
}

func (stubInsertTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestSaveTxDoesNotRecordOutcomeBeforeCommit(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	scope := Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	candidate := Receipt{
		ComparisonVersion: 1,
		Intent:            jsontext.Value(`{"email":"a@example.test"}`),
		ResponseVersion:   1,
		HTTPStatus:        201,
		Response:          jsontext.Value(`{"id":"1"}`),
	}
	_, inserted, err := SaveTx(t.Context(), stubInsertTx{}, scope, candidate)
	if err != nil || !inserted {
		t.Fatalf("SaveTx = (inserted=%t, err=%v), want (true, nil)", inserted, err)
	}
	if _, recorded := oteltest.CollectMetrics(t, reader)["idempotency_outcomes_total"]; recorded {
		t.Fatal("SaveTx recorded idempotency_outcomes_total before transaction commit")
	}
}

func TestRecordOutcomeValidationAndMeterProviderIsolation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		operation string
		outcome   Outcome
	}{
		{"created", "invitations.create", OutcomeCreated},
		{"replayed", "payment.start", OutcomeReplayed},
		{"replayed_race", "cancel_draft", OutcomeReplayedRace},
		{"mismatch", "booking.reserve", OutcomeMismatch},
		{"denied", "invitations.create", OutcomeDenied},
		{"unknown", "cancel_draft", OutcomeUnknown},
		{"in_progress", "create_draft", OutcomeInProgress},
		{"aborted", "booking.reserve", OutcomeAborted},
		{"max_length", "az09" + strings.Repeat("x", 60), OutcomeCreated},
		{"last_initial", "zone.create", OutcomeCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)

			for _, badOp := range []string{"", "/v1/invitations", "BadOp", "op with space", "1leading", "trailing.", "a..b", "a@b.test", strings.Repeat("a", 65)} {
				RecordOutcome(t.Context(), badOp, tc.outcome)
			}
			for _, badOutcome := range []Outcome{"", "invalid", "secret-canary", "timeout", "unavailable"} {
				RecordOutcome(t.Context(), tc.operation, badOutcome)
			}

			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					RecordOutcome(t.Context(), tc.operation, tc.outcome)
				})
			}
			wg.Wait()

			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
			if len(points) != 1 || points[0].Value != 2 {
				t.Fatalf("idempotency_outcomes_total = %+v, want single point with value 2", points)
			}
			op, _ := points[0].Attributes.Value("operation")
			out, _ := points[0].Attributes.Value("op_outcome")
			if op.AsString() != tc.operation || out.AsString() != string(tc.outcome) {
				t.Fatalf("attrs = (%q, %q), want (%q, %q)", op.AsString(), out.AsString(), tc.operation, tc.outcome)
			}
		})
	}
}
