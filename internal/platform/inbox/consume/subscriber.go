package inbox

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	js "github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
)

const (
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

var (
	ErrPull             = errors.New("inbox pull failed")
	ErrFetch            = errors.New("inbox fetch failed")
	ErrMetadataMismatch = errors.New("inbox metadata mismatch")
)

func ValidSubscriptionName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name
}

func (s *Subscriber) Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, apply Apply) error {
	if s == nil || s.pool == nil {
		return ErrConfig
	}
	info, maxDeliver := jetstream.CheckedPullInfo(consumer)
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
		js.WithMessagesErrOnMissingHeartbeat(false),
	)
	if err != nil {
		return ErrPull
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
			return ErrFetch
		}
		md, mdErr := msg.Metadata()
		if mdErr != nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
			return ErrMetadataMismatch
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
	log := deliveryLogger(d).With(slog.Uint64("attempt", attempt))
	defer func() {
		if recover() != nil {
			span.SetStatus(codes.Error, "inbox_panic")
			log.ErrorContext(ctx, "inbox_panic")
			failure = errors.New("inbox delivery interrupted")
		}
	}()
	log.InfoContext(ctx, "inbox_received")
	if retry {
		log.InfoContext(ctx, "inbox_redelivery")
	}
	work, stop := context.WithTimeout(ctx, HandlerBudget-ackReserve)
	defer stop()
	err := process(ctx, work, s.pool, d, apply)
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
