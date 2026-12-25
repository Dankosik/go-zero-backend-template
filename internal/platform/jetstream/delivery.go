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
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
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

type ConsumerSpec struct {
	Stream        string
	Durable       string
	Subject       string
	HandlerBudget time.Duration
}

func (c *Client) Bind(ctx context.Context, spec ConsumerSpec) (js.Consumer, error) {
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	consumer, err := c.JS.Consumer(ctx, spec.Stream, spec.Durable)
	if err != nil {
		return nil, ErrUnavailable
	}
	info := consumer.CachedInfo()
	if info == nil {
		return nil, ErrConsumer
	}
	cfg := info.Config
	if cfg.Durable != spec.Durable || cfg.MemoryStorage || spec.Subject == "" || cfg.FilterSubject != spec.Subject || len(cfg.FilterSubjects) > 0 ||
		cfg.AckPolicy != js.AckExplicitPolicy || cfg.DeliverPolicy != js.DeliverAllPolicy ||
		cfg.HeadersOnly || cfg.InactiveThreshold != 0 || !validLimits(cfg, spec.HandlerBudget) {
		return nil, ErrConsumer
	}
	return consumer, nil
}

const (
	maxRequestBytes = 128 << 10
	maxAckPending   = 2
)

func validLimits(cfg js.ConsumerConfig, budget time.Duration) bool {
	if budget <= 0 || cfg.MaxDeliver < 1 || len(cfg.BackOff) > cfg.MaxDeliver ||
		cfg.MaxRequestBatch < 1 || cfg.MaxRequestMaxBytes != maxRequestBytes || cfg.MaxRequestExpires <= 0 ||
		cfg.MaxAckPending < 1 || cfg.MaxAckPending > maxAckPending {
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
