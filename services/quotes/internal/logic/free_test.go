package logic

import "testing"

func TestFreeQuoteWithOddAmount(t *testing.T) {
	price, err := (QuoteLogic{}).Quote(t.Context(), "local", "free", 999999999)
	if err != nil || price != (Price{}) {
		t.Fatalf("free quote = %+v, %v", price, err)
	}
}
