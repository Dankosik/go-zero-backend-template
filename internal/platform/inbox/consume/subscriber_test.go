package inbox

import (
	"testing"
	"time"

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
