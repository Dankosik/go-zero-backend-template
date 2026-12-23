package relay_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/event"
	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
)

func TestRelayRefusesUnconfirmedOrUnauthorizedPublication(t *testing.T) {
	binding := event.Binding{Subject: "meters.reading.v1", Source: "urn:meters", Type: "reading.v1", Schema: "urn:reading:v1"}
	m, err := binding.Encode("019b9523-d718-7871-9e50-8abedb47bcb7", "meter", 1, time.Now(), []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("METERS", m)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("interrupted authorization", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Authorize: func(ctx context.Context, _ int64, _ outbox.PublishEventV1) error {
				cancel()
				return ctx.Err()
			},
			Publish: func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) {
				t.Fatal("publisher entered during interrupted authorization")
				return nil, nil
			},
		}
		if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted authorization returned %v", err)
		}
	})
	t.Run("cancelled after authorization", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Authorize: func(context.Context, int64, outbox.PublishEventV1) error {
				cancel()
				return nil
			},
			Publish: func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) {
				t.Fatal("publisher entered after cancellation")
				return nil, nil
			},
		}
		if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled before publish: %v", err)
		}
	})
	for _, tc := range []struct {
		name   string
		revoke bool
		ack    *jetstream.PubAck
		err    error
		want   error
		reason string
	}{
		{name: "revoked", revoke: true, want: relay.ErrNotAuthorized, reason: "publication_not_authorized"},
		{name: "missing", want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "wrong stream", ack: &jetstream.PubAck{Stream: "NEXT", Sequence: 1}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "zero sequence", ack: &jetstream.PubAck{Stream: "METERS", Duplicate: true}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "uncertain", ack: &jetstream.PubAck{Stream: "METERS", Sequence: 1}, err: errors.New("private marker"), want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "rejected", err: broker.ErrRejected, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "wrapped rejection", err: fmt.Errorf("private marker: %w", broker.ErrRejected), want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "unavailable", err: broker.ErrUnavailable, want: relay.ErrUnavailable, reason: "publication_unavailable"},
		{name: "cancelled in publisher", err: context.Canceled, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "deadline", err: context.DeadlineExceeded, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "multiple errors", err: errors.Join(broker.ErrRejected, errors.New("private marker")), want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
			var sends int
			w := relay.Worker{
				Authorize: func(_ context.Context, id int64, stored outbox.PublishEventV1) error {
					if tc.revoke || id != 2 || stored.Binding() != pub.Binding() {
						return errors.New("private marker")
					}
					return nil
				},
				Publish: func(ctx context.Context, destination string, msg *nats.Msg) (*jetstream.PubAck, error) {
					sends++
					if _, ok := ctx.Deadline(); !ok || destination != "METERS" || msg.Subject != m.Subject ||
						msg.Header.Get("Nats-Msg-Id") != pub.EventID || !bytes.Equal(msg.Data, m.Data) {
						t.Fatal("unbounded attempt or publication changed")
					}
					return tc.ack, tc.err
				},
			}
			count := 1
			if tc.revoke {
				count = 0
			}
			if err := w.Work(t.Context(), job); !errors.Is(err, tc.want) || err.Error() != tc.reason || sends != count {
				t.Fatalf("got %v after %d sends, want %v (%q) after %d", err, sends, tc.want, tc.reason, count)
			}
		})
	}
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{relay.ErrNotAuthorized, "publication_not_authorized"},
		{relay.ErrUnavailable, "publication_unavailable"},
		{relay.ErrRejected, "publication_rejected"},
		{relay.ErrUnconfirmed, "publication_unconfirmed"},
	} {
		re, ok := tc.err.(jobs.ReasonError) //nolint:errorlint // direct assertion matches jobs.directSafeReason contract
		if !ok || re.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Fatalf("sentinel %v does not satisfy jobs.ReasonError(%q)", tc.err, tc.want)
		}
		if _, wraps := tc.err.(interface{ Unwrap() error }); wraps {
			t.Fatalf("sentinel %v must not implement Unwrap() error", tc.err)
		}
		if _, wraps := tc.err.(interface{ Unwrap() []error }); wraps {
			t.Fatalf("sentinel %v must not implement Unwrap() []error", tc.err)
		}
	}
}

func TestIncompleteRelayRefusedBeforeStartup(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/orders?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	for _, worker := range []*relay.Worker{
		{Authorize: func(context.Context, int64, outbox.PublishEventV1) error { return nil }},
		{Publish: func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) { return nil, nil }},
	} {
		registry := jobs.NewRegistry()
		jobs.Register(registry, outbox.Queue, 1, worker)
		if err := jobs.Run(t.Context(), pool, registry); !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid" {
			t.Errorf("incomplete relay accepted at startup: %v", err)
		}
	}
}
