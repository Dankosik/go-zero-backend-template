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
	if !ValidSubscriptionName("c") || ValidSubscriptionName("") || ValidSubscriptionName(" c ") {
		t.Fatal("ValidSubscriptionName failed boundary check")
	}
}

func TestProcessAndTransactFailClosedOnNilDependencies(t *testing.T) {
	noopApply := func(context.Context, pgx.Tx, Delivery) error { return nil }
	noopWork := func(pgx.Tx) error { return nil }
	finalDelivery := Delivery{Final: true}

	if err := Process(t.Context(), &pgxpool.Pool{}, finalDelivery, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("Process(nil apply) = %v, want ErrConfig", err)
	}
	if err := Process(t.Context(), nil, finalDelivery, noopApply); !errors.Is(err, ErrAccess) {
		t.Fatalf("Process(nil pool) = %v, want ErrAccess", err)
	}
	if err := Transact(t.Context(), &pgxpool.Pool{}, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("Transact(nil work) = %v, want ErrConfig", err)
	}
	if err := Transact(t.Context(), nil, noopWork); !errors.Is(err, ErrAccess) {
		t.Fatalf("Transact(nil pool) = %v, want ErrAccess", err)
	}
}
