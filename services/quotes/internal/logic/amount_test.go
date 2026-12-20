package logic

import "testing"

func TestFreeQuoteRejectsOverLimit(t *testing.T) {
	price, err := (QuoteLogic{}).Quote(t.Context(), "local", "free", maxAmountCents+1)
	if err != ErrInvalidRequest || price != (Price{}) {
		t.Fatalf("over limit = %+v, %v", price, err)
	}
}
