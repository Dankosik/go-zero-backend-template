// Package relay publishes immutable transactional outbox River jobs to NATS JetStream.
package relay

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/event"
	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/runtime/correlation"
)

var errConfiguration = errors.New("publication_worker_incomplete")

// Worker executes outbox PublishEventV1 River jobs by publishing immutable bytes to JetStream.
// Authorize is optional; when set, it verifies the publication before dialing the broker.
type Worker struct {
	river.WorkerDefaults[outbox.PublishEventV1]
	Authorize func(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error
	Publish   func(ctx context.Context, stream string, msg *nats.Msg) (*jetstream.PubAck, error)
}

type confirmation struct {
	Stream    string `json:"stream"`
	Sequence  uint64 `json:"sequence"`
	Duplicate bool   `json:"duplicate"`
}

// ValidateWorker checks that Publish is wired before River registration.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Publish == nil {
		return errConfiguration
	}
	return nil
}

// Work validates, optionally authorizes, and publishes one immutable outbox job.
func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEventV1]) error {
	pub := job.Args
	msg, err := pub.Message()
	if err != nil || job.Queue != outbox.Queue {
		return outbox.ErrInvalid
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if w.Authorize != nil {
		err = w.Authorize(ctx, job.ID, pub)
		if ctx.Err() == context.Canceled && (err == nil || errors.Is(err, context.Canceled)) {
			return context.Canceled
		}
		if err != nil {
			return ErrNotAuthorized
		}
	} else if ctx.Err() == context.Canceled {
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var span trace.Span
	active := trace.SpanContextFromContext(ctx)
	approved := correlation.ParseTraceparent(pub.ApprovedTraceparent)
	if active.IsValid() && (job.Attempt > 1 || !approved.IsValid() || active.TraceID() == approved.TraceID()) {
		ctx, span = otel.Tracer("messaging").Start(ctx, "outbox.publish")
	} else {
		ctx, span = event.StartAttempt(ctx, event.Attempt{
			Name:   "outbox.publish",
			Parent: pub.ApprovedTraceparent,
			Retry:  job.Attempt > 1,
		})
	}
	defer span.End()
	if trace := correlation.Traceparent(ctx); trace != "" {
		msg.Header["traceparent"] = []string{trace}
	}
	ack, err := w.Publish(ctx, pub.Destination, &nats.Msg{
		Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
	})
	if err != nil {
		for ; err != nil; err = errors.Unwrap(err) {
			switch err {
			case broker.ErrUnavailable: //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
				return ErrUnavailable
			case broker.ErrRejected:
				return ErrRejected
			}
		}
		return ErrUnconfirmed
	}
	if ack == nil || ack.Stream != pub.Destination || ack.Sequence == 0 {
		return ErrUnconfirmed
	}
	return river.MetadataSet(ctx, "publication", confirmation{
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}
