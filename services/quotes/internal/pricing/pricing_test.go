package pricing

import "testing"

func TestDiscountCents(t *testing.T) {
	if got := DiscountCents(100); got != 10 {
		t.Fatalf("got %d, want 10", got)
	}
}
