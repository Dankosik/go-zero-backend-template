package jetstream

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

const (
	// DefaultMaxRequestBytes is the default upper bound on MaxRequestMaxBytes validated by Bind.
	DefaultMaxRequestBytes = 128 << 10
	// DefaultMaxAckPending is the default upper bound on MaxAckPending validated by Bind.
	DefaultMaxAckPending = 2
	// PullExpiry is the inbox pull request lifetime and minimum consumer limit.
	PullExpiry = time.Second
)

var (
	// ErrUnconfirmed reports a publish whose broker acknowledgement was not verified.
	ErrUnconfirmed = errors.New("jetstream_unconfirmed")
	// ErrRejected reports a 4xx JetStream API rejection for a publish attempt.
	ErrRejected = errors.New("jetstream_rejected")
	// ErrConsumer reports a durable consumer whose broker settings violate ConsumerSpec.
	ErrConsumer = errors.New("jetstream_consumer")
)

// Publish sends msg to stream with expected-stream verification and matching ce-id/Nats-Msg-Id headers.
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

// ConsumerSpec describes the durable pull consumer invariants checked by Client.Bind.
// Zero MaxAckPending defaults to DefaultMaxAckPending; zero MaxRequestBytes defaults
// to DefaultMaxRequestBytes.
type ConsumerSpec struct {
	Stream          string
	Durable         string
	Subject         string
	HandlerBudget   time.Duration
	MaxAckPending   int
	MaxRequestBytes int
}

// Bind resolves a pre-provisioned durable pull consumer and verifies its delivery limits.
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

// ValidPullLimits reports whether cfg meets the minimum delivery, byte, and expiration limits for a pull subscription.
func ValidPullLimits(cfg js.ConsumerConfig) bool {
	return cfg.MaxDeliver >= 1 && cfg.MaxRequestMaxBytes > 0 && cfg.MaxRequestExpires >= PullExpiry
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
	if !ValidPullLimits(cfg) || len(cfg.BackOff) > cfg.MaxDeliver ||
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
