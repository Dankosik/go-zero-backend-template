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
)

const (
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

func ValidSubscriptionName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name
}

func (s *Subscriber) Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, apply Apply) error {
	if s == nil || s.pool == nil || consumer == nil || apply == nil ||
		!ValidSubscriptionName(logicalConsumer) || !ValidSubscriptionName(generation) {
		return ErrConfig
	}
	info := consumer.CachedInfo()
	if info == nil || info.Config.MaxDeliver < 1 ||
		info.Config.MaxRequestMaxBytes <= 0 || info.Config.MaxRequestExpires <= 0 {
		return ErrConfig
	}
	for ctx.Err() == nil {
		msg, err := pullOne(ctx, consumer, &info.Config)
		if err == nil && msg == nil {
			continue
		}
		var d Delivery
		var delivered uint64
		if err == nil {
			md, mdErr := msg.Metadata()
			if mdErr != nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
				return errors.New("inbox metadata mismatch")
			}
			d = Delivery{
				LogicalConsumer: logicalConsumer, Stream: md.Stream, Generation: generation, Sequence: md.Sequence.Stream,
				Message: event.Message{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()},
				Final:   md.NumDelivered >= uint64(info.Config.MaxDeliver),
			}
			delivered = md.NumDelivered
			err = ctx.Err()
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // clean subscriber shutdown on parent context cancellation
			}
			return err
		}
		if err := s.consume(ctx, msg, d, &info.Config, delivered, apply); err != nil {
			return err
		}
	}
	return nil
}

func pullOne(ctx context.Context, consumer js.Consumer, cfg *js.ConsumerConfig) (js.Msg, error) {
	fetch, cancel := context.WithTimeout(ctx, min(time.Second, cfg.MaxRequestExpires))
	defer cancel()
	batch, err := consumer.Fetch(1, js.FetchMaxBytes(cfg.MaxRequestMaxBytes), js.FetchContext(fetch))
	if err != nil {
		return nil, errors.New("inbox pull failed")
	}
	msg := <-batch.Messages()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := batch.Error(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return nil, errors.New("inbox fetch failed")
	}
	return msg, nil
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
	slog.InfoContext(ctx, "inbox_received")
	if retry {
		slog.InfoContext(ctx, "inbox_redelivery")
	}
	work, stop := context.WithTimeout(ctx, HandlerBudget-ackReserve)
	defer stop()
	err := Process(work, s.pool, d, apply)
	switch {
	case err == nil:
		if msg.DoubleAck(ctx) != nil {
			slog.ErrorContext(ctx, "inbox_ack_uncertain")
			return nil
		}
		slog.InfoContext(ctx, "inbox_acknowledged")
	case errors.Is(err, ErrUncertain):
		slog.ErrorContext(ctx, "inbox_uncertain")
	case errors.Is(err, ErrQuarantined):
		if msg.Term() != nil {
			slog.ErrorContext(ctx, "inbox_term_uncertain")
			return nil
		}
		slog.InfoContext(ctx, "inbox_terminated")
	default:
		if msg.NakWithDelay(retryDelay(cfg, attempt)) != nil {
			slog.ErrorContext(ctx, "inbox_retry_uncertain")
			return nil
		}
		slog.InfoContext(ctx, "inbox_retry")
	}
	return nil
}
