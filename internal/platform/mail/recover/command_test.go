package mailrecover

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"example.com/backend/internal/platform/recovery"
)

func TestPublicErrorMappingAndRedaction(t *testing.T) {
	t.Parallel()
	const marker = "privateMarkerCanary914"
	for _, tc := range []struct {
		name string
		in   error
		want error
	}{
		{"denied", fmt.Errorf("%w: %s", ErrDenied, marker), ErrDenied},
		{"recovery_config", fmt.Errorf("%w: %s", recovery.ErrConfig, marker), ErrDenied},
		{"recovery_approval", fmt.Errorf("%w: %s", recovery.ErrApproval, marker), ErrDenied},
		{"recovery_usage", fmt.Errorf("%w: %s", recovery.ErrUsage, marker), ErrDenied},
		{"ineligible", fmt.Errorf("%w: %s", ErrIneligible, marker), ErrIneligible},
		{"running", fmt.Errorf("%w: %s", ErrRunning, marker), ErrRunning},
		{"conflict", fmt.Errorf("%w: %s", ErrConflict, marker), ErrConflict},
		{"outcome_unknown", fmt.Errorf("%w: %s", ErrOutcomeUnknown, marker), ErrOutcomeUnknown},
		{"unavailable", fmt.Errorf("%w: %s", ErrUnavailable, marker), ErrUnavailable},
		{"unexpected", errors.New("postgres detail: " + marker), ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := publicError(tc.in)
			if !errors.Is(got, tc.want) || got.Error() != tc.want.Error() {
				t.Fatalf("publicError(%v) = %v, want %v", tc.in, got, tc.want)
			}
			if strings.Contains(got.Error(), marker) {
				t.Fatalf("publicError leaked marker: %q", got.Error())
			}
		})
	}
}
