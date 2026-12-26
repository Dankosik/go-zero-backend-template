// Package inbox implements transactional event consumption, deduplication,
// durable quarantine, and atomic single-transaction redrive over PostgreSQL and NATS JetStream.
package inbox

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	js "github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
)

const (
	// HandlerBudget bounds total processing and acknowledgement time for one delivery.
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

// ValidSubscriptionName reports whether name is non-empty and free of surrounding whitespace.
func ValidSubscriptionName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name
}

// ValidConsumer reports whether consumer carries cached JetStream configuration
// meeting the minimum pull limits checked by [jetstream.CheckPullLimits].
func ValidConsumer(consumer js.Consumer) bool {
	info, _ := checkedConsumerInfo(consumer)
	return info != nil
}

func checkedConsumerInfo(consumer js.Consumer) (*js.ConsumerInfo, uint64) {
	if consumer == nil {
		return nil, 0
	}
	info := consumer.CachedInfo()
	if info == nil {
		return nil, 0
	}
	limit, ok := jetstream.CheckPullLimits(info.Config)
	if !ok {
		return nil, 0
	}
	return info, limit
}

// Run consumes deliveries sequentially from consumer using native Consumer.Messages
// until ctx is canceled or an unrecoverable subscription error occurs.
// Cancellation stops new reads. Run waits for any delivery already being handled
// to finish within [HandlerBudget], which includes time reserved for acknowledgement.
func (s *Subscriber) Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, apply Apply) error {
	if s == nil || s.pool == nil {
		return ErrConfig
	}
	info, maxDeliver := checkedConsumerInfo(consumer)
	if info == nil || apply == nil ||
		!ValidSubscriptionName(logicalConsumer) || !ValidSubscriptionName(generation) {
		return ErrConfig
	}
	if ctx.Err() != nil {
		return nil
	}
	iter, err := consumer.Messages(
		js.PullMaxMessagesWithBytesLimit(1, info.Config.MaxRequestMaxBytes),
		js.PullExpiry(jetstream.PullExpiry),
		// Let the iterator issue another pull after a missing heartbeat.
		js.WithMessagesErrOnMissingHeartbeat(false),
	)
	if err != nil {
		return errors.New("inbox pull failed")
	}
	defer iter.Stop()
	stopOnCancel := context.AfterFunc(ctx, iter.Stop)
	defer stopOnCancel()

	for ctx.Err() == nil {
		msg, err := iter.Next(js.NextContext(ctx))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("inbox fetch failed")
		}
		md, mdErr := msg.Metadata()
		if mdErr != nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
			return errors.New("inbox metadata mismatch")
		}
		if ctx.Err() != nil {
			return nil
		}
		d := Delivery{
			LogicalConsumer: logicalConsumer, Stream: md.Stream, Generation: generation, Sequence: md.Sequence.Stream,
			Message: event.Message{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()},
			Final:   md.NumDelivered >= maxDeliver,
		}
		if err := s.consume(ctx, msg, d, &info.Config, md.NumDelivered, apply); err != nil {
			return err
		}
	}
	return nil
}

func retryDelay(cfg *js.ConsumerConfig, attempt uint64) time.Duration {
	delay := cfg.AckWait
	if n := len(cfg.BackOff); n != 0 {
		delay = cfg.BackOff[min(attempt, uint64(n))-1]
	}
	if delay <= HandlerBudget {
		return HandlerBudget
	}
	return delay - rand.N(min(delay/10, delay-HandlerBudget)) //nolint:gosec // G404: non-security retry jitter
}

func (s *Subscriber) consume(parent context.Context, msg js.Msg, d Delivery, cfg *js.ConsumerConfig, attempt uint64, apply Apply) (failure error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), HandlerBudget)
	defer cancel()
	retry := attempt > 1
	var span trace.Span
	if retry {
		ctx, span = d.Message.StartRetryAttempt(ctx, "inbox.receive")
	} else {
		ctx, span = d.Message.StartAttempt(ctx, "inbox.receive")
	}
	defer span.End()
	defer func() {
		if recover() != nil {
			failure = errors.New("inbox delivery interrupted")
		}
	}()
	log := slog.Default().With(
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence),
		slog.Uint64("attempt", attempt),
	)
	log.InfoContext(ctx, "inbox_received")
	if retry {
		log.InfoContext(ctx, "inbox_redelivery")
	}
	work, stop := context.WithTimeout(ctx, HandlerBudget-ackReserve)
	defer stop()
	err := Process(work, s.pool, d, apply)
	switch {
	case err == nil:
		if msg.DoubleAck(ctx) != nil {
			log.ErrorContext(ctx, "inbox_ack_uncertain")
			return nil
		}
		log.InfoContext(ctx, "inbox_acknowledged")
	case errors.Is(err, ErrUncertain):
		log.ErrorContext(ctx, "inbox_uncertain")
	case errors.Is(err, ErrQuarantined):
		if msg.Term() != nil {
			log.ErrorContext(ctx, "inbox_term_uncertain")
			return nil
		}
		log.InfoContext(ctx, "inbox_terminated")
	default:
		delay := retryDelay(cfg, attempt)
		if msg.NakWithDelay(delay) != nil {
			log.ErrorContext(ctx, "inbox_retry_uncertain", slog.Duration("retry_delay", delay))
			return nil
		}
		log.InfoContext(ctx, "inbox_retry", slog.Duration("retry_delay", delay))
	}
	return nil
}
