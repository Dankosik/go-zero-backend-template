package jetstream

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

const (
	DefaultMaxRequestBytes = 128 << 10
	DefaultMaxAckPending   = 2
	PullExpiry             = time.Second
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
	ids, eventIDs := msg.Header[js.MsgIDHeader], msg.Header["ce-id"]
	if len(ids) != 1 || len(eventIDs) != 1 || ids[0] == "" || ids[0] != eventIDs[0] {
		return nil, ErrConfig
	}
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ack, err := c.JS.PublishMsg(publishCtx, msg, js.WithExpectStream(stream), js.WithRetryAttempts(0))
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
	Stream          string
	Durable         string
	Subject         string
	HandlerBudget   time.Duration
	MaxAckPending   int
	MaxRequestBytes int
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
		cfg.HeadersOnly || cfg.InactiveThreshold != 0 || !validLimits(cfg, spec) {
		return nil, ErrConsumer
	}
	return consumer, nil
}

func CheckPullLimits(cfg js.ConsumerConfig) (maxDeliver uint64, ok bool) {
	limit := cfg.MaxDeliver
	if limit < 1 || cfg.MaxRequestMaxBytes < 1 || cfg.MaxRequestExpires < PullExpiry {
		return 0, false
	}
	return uint64(limit), true
}

func CheckedPullInfo(consumer js.Consumer) (*js.ConsumerInfo, uint64) {
	if consumer == nil {
		return nil, 0
	}
	info := consumer.CachedInfo()
	if info == nil {
		return nil, 0
	}
	limit, ok := CheckPullLimits(info.Config)
	if !ok {
		return nil, 0
	}
	return info, limit
}

func validLimits(cfg js.ConsumerConfig, spec ConsumerSpec) bool {
	if spec.HandlerBudget <= 0 || spec.MaxAckPending < 0 || spec.MaxRequestBytes < 0 {
		return false
	}
	maxAckPending := spec.MaxAckPending
	if maxAckPending == 0 {
		maxAckPending = DefaultMaxAckPending
	}
	maxRequestBytes := spec.MaxRequestBytes
	if maxRequestBytes == 0 {
		maxRequestBytes = DefaultMaxRequestBytes
	}
	if _, ok := CheckPullLimits(cfg); !ok || len(cfg.BackOff) > cfg.MaxDeliver ||
		cfg.MaxRequestBatch < 1 || cfg.MaxRequestMaxBytes > maxRequestBytes ||
		cfg.MaxAckPending < 1 || cfg.MaxAckPending > maxAckPending {
		return false
	}
	if len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0] {
		return false
	}
	for _, interval := range cfg.BackOff {
		if interval < spec.HandlerBudget {
			return false
		}
	}
	return cfg.AckWait >= spec.HandlerBudget
}
