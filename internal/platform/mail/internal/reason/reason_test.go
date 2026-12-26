package reason_test

import (
	"testing"

	"example.com/backend/internal/platform/mail/internal/reason"
)

func TestJobReasonCodes(t *testing.T) {
	for _, tc := range []struct {
		err  reason.Error
		code string
	}{
		{reason.ErrRetryable, "mail_retryable"},
		{reason.ErrPermanent, "mail_permanent"},
		{reason.ErrRateLimited, "mail_rate_limited"},
		{reason.ErrRenderFailed, "mail_render_failed"},
		{reason.ErrRecipientMissing, "mail_recipient_missing"},
		{reason.ErrSourceUnavailable, "mail_source_unavailable"},
		{0, ""},
		{255, ""},
	} {
		if got := tc.err.JobReason(); got != tc.code {
			t.Errorf("reason %d produced %q, want %q", tc.err, got, tc.code)
		}
	}
}
