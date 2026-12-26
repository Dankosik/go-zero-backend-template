package mailworker

import (
	"testing"
	"time"
)

func TestDeliveryAttemptExpiry(t *testing.T) {
	deadline := time.Unix(1_000, 0)
	attempt := deliveryAttempt{sendDeadline: deadline}
	if attempt.expiredAt(deadline.Add(-time.Nanosecond)) {
		t.Fatal("delivery expired before its deadline")
	}
	if !attempt.expiredAt(deadline) {
		t.Fatal("delivery remained eligible at its deadline")
	}
	if !attempt.expiredAt(deadline.Add(time.Nanosecond)) {
		t.Fatal("delivery remained eligible after its deadline")
	}
}
