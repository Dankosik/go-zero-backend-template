package jetstream

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

var (
	ErrUnconfirmed = errors.New("jetstream_unconfirmed")
	ErrRejected    = errors.New("jetstream_rejected")
	ErrConsumer    = errors.New("jetstream_consumer")
)

func (c *Client) Publish(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
	if stream == "" || msg == nil {
		return nil, ErrConfig
	}
	id := msg.Header.Get(js.MsgIDHeader)
	if id == "" || id != msg.Header.Get("ce-id") {
		return nil, ErrConfig
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ack, err := c.JS.PublishMsg(ctx, msg, js.WithExpectStream(stream), js.WithRetryAttempts(0))
	if err != nil {
		if errors.Is(err, nats.ErrReconnectBufExceeded) || errors.Is(err, js.ErrNoStreamResponse) {
			return nil, ErrUnavailable
		}
		if api, ok := errors.AsType[*js.APIError](err); ok && api.Code >= 400 && api.Code < 500 && api.ErrorCode != 0 {
			return nil, ErrRejected
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrUnconfirmed
	}
	if ack == nil || ack.Stream != stream || ack.Sequence == 0 {
		return nil, ErrUnconfirmed
	}
	return ack, nil
}

func (c *Client) Bind(ctx context.Context, stream, durable, subject string, handlerBudget time.Duration) (js.Consumer, error) {
	consumer, err := c.JS.Consumer(ctx, stream, durable)
	if err != nil {
		return nil, ErrUnavailable
	}
	cfg := consumer.CachedInfo().Config
	if cfg.Durable != durable || cfg.MemoryStorage || subject == "" || cfg.FilterSubject != subject || len(cfg.FilterSubjects) > 0 ||
		cfg.AckPolicy != js.AckExplicitPolicy || cfg.DeliverPolicy != js.DeliverAllPolicy ||
		cfg.HeadersOnly || cfg.InactiveThreshold != 0 || !validLimits(cfg, handlerBudget) {
		return nil, ErrConsumer
	}
	return consumer, nil
}

func validLimits(cfg js.ConsumerConfig, budget time.Duration) bool {
	if budget <= 0 || cfg.MaxDeliver < 1 || len(cfg.BackOff) > cfg.MaxDeliver ||
		cfg.MaxRequestBatch < 1 || cfg.MaxRequestMaxBytes != 131072 || cfg.MaxRequestExpires <= 0 ||
		cfg.MaxAckPending < 1 || cfg.MaxAckPending > 2 {
		return false
	}
	if len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0] {
		return false
	}
	for _, interval := range cfg.BackOff {
		if interval < budget {
			return false
		}
	}
	return cfg.AckWait >= budget
}
