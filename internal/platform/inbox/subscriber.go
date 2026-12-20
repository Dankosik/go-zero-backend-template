package inbox

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/event"

	js "github.com/nats-io/nats.go/jetstream"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

func Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, handle func(context.Context, Delivery) error) error {
	info := consumer.CachedInfo()
	if logicalConsumer == "" || generation == "" || info == nil || info.Config.MaxDeliver < 1 ||
		info.Config.MaxRequestMaxBytes <= 0 || info.Config.MaxRequestExpires <= 0 {
		return errors.New("invalid inbox subscription")
	}
	for ctx.Err() == nil {
		fetch, cancel := context.WithTimeout(ctx, min(time.Second, info.Config.MaxRequestExpires))
		batch, err := consumer.Fetch(1, js.FetchMaxBytes(info.Config.MaxRequestMaxBytes), js.FetchContext(fetch))
		if err != nil {
			cancel()
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("inbox pull failed")
		}
		msg := <-batch.Messages()
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err := batch.Error(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return errors.New("inbox fetch failed")
		}
		if msg == nil {
			continue
		}
		md, err := msg.Metadata()
		if err != nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
			return errors.New("inbox metadata mismatch")
		}
		d := Delivery{
			LogicalConsumer: logicalConsumer, Stream: md.Stream, Generation: generation, Sequence: md.Sequence.Stream,
			Message: event.Message{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()},
			Final:   md.NumDelivered >= uint64(info.Config.MaxDeliver),
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := consume(ctx, msg, d, md.NumDelivered > 1, handle); err != nil {
			return err
		}
	}
	return nil
}

func consume(parent context.Context, msg js.Msg, d Delivery, retry bool, handle func(context.Context, Delivery) error) (failure error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), HandlerBudget)
	defer cancel()
	ctx, span := d.Message.StartAttempt(ctx, "inbox.receive", retry)
	defer span.End()
	defer func() {
		if recover() != nil {
			failure = errors.New("inbox delivery interrupted")
		}
	}()
	logger := logx.WithContext(ctx)
	logger.Info("inbox_received")
	if retry {
		logger.Info("inbox_redelivery")
	}
	work, stop := context.WithTimeout(ctx, HandlerBudget-ackReserve)
	defer stop()
	err := handle(work, d)
	switch {
	case err == nil:
		if msg.DoubleAck(ctx) != nil {
			logger.Error("inbox_ack_uncertain")
			return nil
		}
		logger.Info("inbox_acknowledged")
	case errors.Is(err, ErrQuarantined):
		if msg.Term() != nil {
			logger.Error("inbox_term_uncertain")
			return nil
		}
		logger.Info("inbox_terminated")
	case errors.Is(err, ErrUncertain):
		logger.Error("inbox_uncertain")
	default:
		if msg.NakWithDelay(time.Second) != nil {
			logger.Error("inbox_retry_uncertain")
			return nil
		}
		logger.Info("inbox_retry")
	}
	return nil
}
