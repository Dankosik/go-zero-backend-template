package logic

import "testing"

func TestTierIsCaseSensitive(t *testing.T) {
	if rate, ok := paidRate("Priority"); ok || rate != 0 {
		t.Fatalf("unexpected rate %d, accepted %v", rate, ok)
	}
}
