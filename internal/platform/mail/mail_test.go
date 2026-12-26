package mail_test

import (
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
)

func TestSendTimeoutBounds(t *testing.T) {
	for _, tc := range []struct {
		ms   int64
		want time.Duration
	}{{0, 5 * time.Second}, {99, 0}, {100, 100 * time.Millisecond}, {7000, 7 * time.Second}, {7001, 0}, {18_446_744_074_710, 0}} {
		if got, ok := mail.ResolveSendTimeoutMillis(tc.ms); got != tc.want || ok != (tc.want > 0) {
			t.Errorf("%d ms returned %v, %v", tc.ms, got, ok)
		}
	}
}

func TestReceiptValid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		receipt mail.Receipt
		want    bool
	}{
		{name: "accepted", receipt: mail.Receipt{Provider: "smtp", MessageID: "123@example.test"}, want: true},
		{name: "at limits", receipt: mail.Receipt{Provider: strings.Repeat("x", 64), MessageID: strings.Repeat("y", 256)}, want: true},
		{name: "missing provider", receipt: mail.Receipt{MessageID: "123@example.test"}},
		{name: "missing message id", receipt: mail.Receipt{Provider: "resend"}},
		{name: "provider too long", receipt: mail.Receipt{Provider: strings.Repeat("x", 65), MessageID: "id"}},
		{name: "message id too long", receipt: mail.Receipt{Provider: "resend", MessageID: strings.Repeat("y", 257)}},
		{name: "unsafe provider", receipt: mail.Receipt{Provider: "smtp\r\nsecret", MessageID: "id"}},
		{name: "unsafe message id", receipt: mail.Receipt{Provider: "smtp", MessageID: "id\r\nsecret"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.receipt.Valid(); got != tc.want {
				t.Fatalf("Receipt.Valid() = %v, want %v", got, tc.want)
			}
		})
	}
}
