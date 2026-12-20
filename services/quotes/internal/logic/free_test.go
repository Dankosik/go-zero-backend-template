package logic

import "testing"

func TestFreeQuoteWithOddAmount(t *testing.T) {
	price, err := (QuoteLogic{}).Quote(t.Context(), "local", "free", 123)
	if err != nil || price != (Price{}) {
		t.Fatalf("free quote = %+v, %v", price, err)
	}
}
