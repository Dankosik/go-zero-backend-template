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

// CheckPullLimits returns the delivery limit for comparison with message metadata.
// It rejects unbounded delivery, missing byte limits, and pull requests that expire too soon.
func CheckPullLimits(cfg js.ConsumerConfig) (maxDeliver uint64, ok bool) {
	limit := cfg.MaxDeliver
	if limit < 1 || cfg.MaxRequestMaxBytes < 1 || cfg.MaxRequestExpires < PullExpiry {
		return 0, false
	}
	return uint64(limit), true
}

// CheckedPullInfo reads the consumer's cached info once and returns that snapshot
// with its delivery limit if it meets [CheckPullLimits]. It returns nil and zero
// if the consumer or its cached info is missing or the limits are invalid.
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
