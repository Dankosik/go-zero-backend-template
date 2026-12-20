package relay

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox"
)

var errNotAuthorized = errors.New("publication_not_authorized")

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

func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEventV1]) error {
	pub := job.Args
	msg, err := pub.Message()
	if err != nil || job.Queue != outbox.Queue {
		return outbox.ErrInvalid
	}
	if w.Authorize == nil {
		return errNotAuthorized
	}
	err = w.Authorize(ctx, job.ID, pub)
	if ctx.Err() == context.Canceled && (err == nil || errors.Is(err, context.Canceled)) {
		return context.Canceled
	}
	if err != nil {
		return errNotAuthorized
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx, span := event.StartAttempt(ctx, "outbox.publish", pub.ApprovedTraceparent, job.Attempt > 1)
	defer span.End()
	if trace := event.Traceparent(ctx); trace != "" {
		msg.Header["traceparent"] = []string{trace}
	}
	ack, err := w.Publish(ctx, pub.Destination, &nats.Msg{
		Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
	})
	if err != nil || ack == nil || ack.Stream != pub.Destination || ack.Sequence == 0 {
		return errors.New("publication_unconfirmed")
	}
	return river.MetadataSet(ctx, "publication", confirmation{ack.Stream, ack.Sequence, ack.Duplicate})
}
