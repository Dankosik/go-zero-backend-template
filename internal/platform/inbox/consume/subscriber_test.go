package inbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
)

type stubConsumer struct {
	js.Consumer
	info *js.ConsumerInfo
}

func (c stubConsumer) CachedInfo() *js.ConsumerInfo {
	return c.info
}

func validConsumerInfo() *js.ConsumerInfo {
	return &js.ConsumerInfo{
		Stream: "ORDERS",
		Name:   "AUDIT_ORDER_DRAFTED",
		Config: js.ConsumerConfig{
			MaxDeliver:         1,
			MaxRequestMaxBytes: 131072,
			MaxRequestExpires:  5 * time.Second,
		},
	}
}

func TestRetryDelayFollowsDurable(t *testing.T) {
	cfg := js.ConsumerConfig{AckWait: 3 * time.Second, BackOff: []time.Duration{3 * time.Second, 8 * time.Second}}
	check := func(attempt uint64, minDelay, maxDelay time.Duration) {
		t.Helper()
		if got := retryDelay(&cfg, attempt); got < minDelay || got > maxDelay {
			t.Fatalf("delivery %d delay %v outside [%v, %v]", attempt, got, minDelay, maxDelay)
		}
	}
	check(1, 2700*time.Millisecond, 3*time.Second)
	check(2, 7200*time.Millisecond, 8*time.Second)
	check(3, 7200*time.Millisecond, 8*time.Second)
	cfg.BackOff = nil
	check(4, 2700*time.Millisecond, 3*time.Second)
	cfg.AckWait = HandlerBudget
	check(1, HandlerBudget, HandlerBudget)
}

func TestSubscriberFailClosedOnNilAndCanceledStartup(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()

	if err := CheckAccess(t.Context(), &pgxpool.Pool{}, ""); !errors.Is(err, ErrConfig) {
		t.Fatalf("CheckAccess(empty query) = %v, want ErrConfig", err)
	}
	if err := CheckAccess(t.Context(), &pgxpool.Pool{}, "   \t\n"); !errors.Is(err, ErrConfig) {
		t.Fatalf("CheckAccess(blank query) = %v, want ErrConfig", err)
	}
	if err := CheckAccess(t.Context(), nil, "SELECT true"); !errors.Is(err, ErrAccess) {
		t.Fatalf("CheckAccess(nil pool) = %v, want ErrAccess", err)
	}
	if err := CheckAccess(canceled, &pgxpool.Pool{}, "SELECT true"); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
	}
	if _, err := NewSubscriber(t.Context(), nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("NewSubscriber(nil) = %v, want ErrAccess", err)
	}
	if _, err := NewSubscriber(canceled, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewSubscriber(canceled) = %v, want context.Canceled", err)
	}
	if _, err := NewSubscriber(expired, &pgxpool.Pool{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewSubscriber(expired) = %v, want context.DeadlineExceeded", err)
	}

	noopApply := func(context.Context, pgx.Tx, Delivery) error { return nil }
	validCons := stubConsumer{info: validConsumerInfo()}
	sub := &Subscriber{pool: &pgxpool.Pool{}}

	if err := sub.Run(canceled, validCons, "c", "g1", noopApply); err != nil {
		t.Fatalf("valid pre-canceled Run control = %v, want nil", err)
	}

	var nilSub *Subscriber
	badInfo := func(mutate func(*js.ConsumerInfo)) js.Consumer {
		info := validConsumerInfo()
		mutate(info)
		return stubConsumer{info: info}
	}
	for _, tc := range []struct {
		name     string
		receiver *Subscriber
		consumer js.Consumer
		logical  string
		gen      string
		apply    Apply
	}{
		{"nil_receiver", nilSub, validCons, "c", "g1", noopApply},
		{"nil_pool", &Subscriber{}, validCons, "c", "g1", noopApply},
		{"nil_consumer", sub, nil, "c", "g1", noopApply},
		{"nil_apply", sub, validCons, "c", "g1", nil},
		{"empty_logical", sub, validCons, "", "g1", noopApply},
		{"padded_logical", sub, validCons, " c ", "g1", noopApply},
		{"empty_generation", sub, validCons, "c", "", noopApply},
		{"padded_generation", sub, validCons, "c", " g1 ", noopApply},
		{"nil_cached_info", sub, stubConsumer{}, "c", "g1", noopApply},
		{"zero_max_deliver", sub, badInfo(func(i *js.ConsumerInfo) { i.Config.MaxDeliver = 0 }), "c", "g1", noopApply},
		{"zero_max_bytes", sub, badInfo(func(i *js.ConsumerInfo) { i.Config.MaxRequestMaxBytes = 0 }), "c", "g1", noopApply},
		{"zero_max_expires", sub, badInfo(func(i *js.ConsumerInfo) { i.Config.MaxRequestExpires = 0 }), "c", "g1", noopApply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.receiver.Run(canceled, tc.consumer, tc.logical, tc.gen, tc.apply); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", tc.name, err)
			}
		})
	}
}
