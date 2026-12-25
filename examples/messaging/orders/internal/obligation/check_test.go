package obligation_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/internal/drafted"
	ordersv1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/outbox/record"
)

type stubRow struct {
	binding []byte
	err     error
}

func (r stubRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	dst, ok := dest[0].(*[]byte)
	if !ok {
		return errors.New("unexpected scan target")
	}
	*dst = r.binding
	return nil
}

type stubQuerier struct {
	row   stubRow
	calls int
	args  []any
}

func (q *stubQuerier) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	q.calls++
	q.args = args
	return q.row
}

func samplePublication(t *testing.T) (outbox.PublishEventV1, string) {
	t.Helper()
	draftID := uuid.NewV7().String()
	msg, err := drafted.Encode(uuid.NewV7().String(), time.Unix(1700000000, 0).UTC(), &ordersv1.OrderDrafted{
		DraftId:       draftID,
		ProductId:     uuid.New().String(),
		Quantity:      new(int32(2)),
		AmountMinor:   new(int64(500)),
		Currency:      "USD",
		OfferRevision: new(int64(3)),
	})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New(drafted.Destination, msg)
	if err != nil {
		t.Fatal(err)
	}
	return pub, draftID
}

func TestCheck(t *testing.T) {
	pub, draftID := samplePublication(t)
	binding := pub.Binding()
	const jobID int64 = 42

	t.Run("valid", func(t *testing.T) {
		q := &stubQuerier{row: stubRow{binding: binding[:]}}
		if err := obligation.Check(t.Context(), q, jobID, pub); err != nil {
			t.Fatalf("valid obligation rejected: %v", err)
		}
		if q.calls != 1 || len(q.args) != 3 || q.args[0] != jobID || q.args[1] != pub.EventID || q.args[2] != draftID {
			t.Fatalf("unexpected query args: calls=%d args=%v", q.calls, q.args)
		}
	})

	t.Run("wrong_destination", func(t *testing.T) {
		bad := pub
		bad.Destination = "OTHER"
		q := &stubQuerier{row: stubRow{binding: binding[:]}}
		if err := obligation.Check(t.Context(), q, jobID, bad); !errors.Is(err, obligation.ErrInvalid) || q.calls != 0 {
			t.Fatalf("got err=%v calls=%d, want ErrInvalid without query", err, q.calls)
		}
	})

	t.Run("corrupt_publication", func(t *testing.T) {
		bad := pub
		bad.PayloadBase64 = "not-base64!"
		q := &stubQuerier{row: stubRow{binding: binding[:]}}
		if err := obligation.Check(t.Context(), q, jobID, bad); !errors.Is(err, obligation.ErrInvalid) || q.calls != 0 {
			t.Fatalf("got err=%v calls=%d, want ErrInvalid without query", err, q.calls)
		}
	})

	t.Run("missing_row", func(t *testing.T) {
		q := &stubQuerier{row: stubRow{err: pgx.ErrNoRows}}
		if err := obligation.Check(t.Context(), q, jobID, pub); !errors.Is(err, obligation.ErrInvalid) || q.calls != 1 {
			t.Fatalf("got err=%v calls=%d, want ErrInvalid", err, q.calls)
		}
	})

	t.Run("storage_error_preserved", func(t *testing.T) {
		dbErr := errors.New("connection refused")
		q := &stubQuerier{row: stubRow{err: dbErr}}
		err := obligation.Check(t.Context(), q, jobID, pub)
		if !errors.Is(err, dbErr) || errors.Is(err, obligation.ErrInvalid) {
			t.Fatalf("got %v, want underlying db error distinct from ErrInvalid", err)
		}
	})

	t.Run("binding_mismatch", func(t *testing.T) {
		tampered := binding
		tampered[0] ^= 0xff
		q := &stubQuerier{row: stubRow{binding: tampered[:]}}
		if err := obligation.Check(t.Context(), q, jobID, pub); !errors.Is(err, obligation.ErrInvalid) || q.calls != 1 {
			t.Fatalf("got err=%v calls=%d, want ErrInvalid", err, q.calls)
		}
	})
}
