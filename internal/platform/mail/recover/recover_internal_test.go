package mailrecover

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	mailworker "example.com/backend/internal/platform/mail/worker"
)

func TestPrepareRemoteMatchesEquivalentSendByLocations(t *testing.T) {
	t.Parallel()

	utcSendBy := time.Date(2026, 12, 25, 12, 30, 0, 0, time.UTC)
	fixedLoc := time.FixedZone("UTC+3", 3*60*60)
	sameInstantOtherLoc := utcSendBy.In(fixedLoc)

	candidate := mailworker.Delivery{
		ID:              "20000000-0000-4000-8000-00000000000b",
		DeliveryKey:     "invitation:20000000-0000-4000-8000-00000000000b",
		SourceKind:      "invitation",
		SourceID:        "30000000-0000-4000-8000-00000000000c",
		TemplateName:    "invitation",
		TemplateVersion: 1,
		SendBy:          utcSendBy,
	}
	wantPrepared := mailworker.Prepared{
		Eligible: true,
		To:       "guest@example.test",
		Subject:  "Invitation",
		Text:     "Plain",
		HTML:     "<p>HTML</p>",
	}
	h := Handler{
		PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return wantPrepared, nil
		},
	}

	t.Run("retry_same_instant_different_location", func(t *testing.T) {
		t.Parallel()
		prepare := prepareRemote(t.Context(), Approval{Action: ActionRetry}, h, candidate)
		locked := candidate
		locked.SendBy = sameInstantOtherLoc
		got, err := prepare(t.Context(), nil, locked)
		if err != nil || got != wantPrepared {
			t.Fatalf("prepareRemote(same instant, different location) = (%+v, %v), want (%+v, nil)", got, err, wantPrepared)
		}
	})

	t.Run("reissue_same_instant_different_location", func(t *testing.T) {
		t.Parallel()
		a := Approval{
			Action:             ActionReissue,
			ReissueSendBy:      sameInstantOtherLoc,
			ReissueTemplateVer: 2,
		}
		prepare := prepareRemote(t.Context(), a, h, candidate)
		locked := candidate
		locked.TemplateVersion = 2
		locked.SendBy = sameInstantOtherLoc
		got, err := prepare(t.Context(), nil, locked)
		if err != nil || got != wantPrepared {
			t.Fatalf("prepareRemote(reissue same instant, different location) = (%+v, %v), want (%+v, nil)", got, err, wantPrepared)
		}
	})

	t.Run("different_instant_rejected", func(t *testing.T) {
		t.Parallel()
		prepare := prepareRemote(t.Context(), Approval{Action: ActionRetry}, h, candidate)
		locked := candidate
		locked.SendBy = utcSendBy.Add(time.Second)
		if _, err := prepare(t.Context(), nil, locked); !errors.Is(err, ErrConflict) {
			t.Fatalf("prepareRemote(different instant) = %v, want ErrConflict", err)
		}
	})

	t.Run("different_field_rejected", func(t *testing.T) {
		t.Parallel()
		prepare := prepareRemote(t.Context(), Approval{Action: ActionRetry}, h, candidate)
		locked := candidate
		locked.TemplateVersion = 2
		if _, err := prepare(t.Context(), nil, locked); !errors.Is(err, ErrConflict) {
			t.Fatalf("prepareRemote(different TemplateVersion) = %v, want ErrConflict", err)
		}
	})
}

type stubRecoverTransport struct {
	scope  string
	window time.Duration
}

func (s stubRecoverTransport) DedupeScope() string              { return s.scope }
func (s stubRecoverTransport) IdempotencyWindow() time.Duration { return s.window }
func (stubRecoverTransport) Prepare(mailworker.ProviderRequest) (mailworker.Outbound, error) {
	return mailworker.Outbound{
		RequestSHA256: sha256.Sum256([]byte("payload")),
		Send: func(context.Context) (mailworker.SendResult, error) {
			return mailworker.SendResult{}, nil
		},
	}, nil
}

func TestReportAndDiagnosticsPreserveNullableSemantics(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("empty_last_error_code_stays_empty_and_unset_scope_stays_nil", func(t *testing.T) {
		t.Parallel()
		state := deliveryState{
			delivery: deliveryRow{
				delivery: mailworker.Delivery{ID: "20000000-0000-4000-8000-00000000000b", SendBy: now.Add(time.Hour)},
				status:   statusPending,
				dbNow:    now,
			},
		}
		rep := state.report()
		if rep.LastErrorCode != "" {
			t.Fatalf("LastErrorCode = %q, want empty string", rep.LastErrorCode)
		}
		if rep.JobState != JobStateMissing || rep.Closed || rep.DuplicateRisk {
			t.Fatalf("unexpected report baseline: %+v", rep)
		}

		remoteCalled := false
		populateDiagnostics(t.Context(), nil, state.delivery, Handler{
			Transport: stubRecoverTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
			PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
				remoteCalled = true
				return mailworker.Prepared{}, nil
			},
		}, &rep)
		if remoteCalled {
			t.Fatal("populateDiagnostics must never call PrepareRemote")
		}
		if rep.ScopeMatches != nil {
			t.Fatalf("ScopeMatches = %v, want nil when dedupe_scope unset on non-uncertain row", *rep.ScopeMatches)
		}
	})

	t.Run("uncertain_row_with_empty_scope_reports_false_and_maps_error_codes", func(t *testing.T) {
		t.Parallel()
		uncertainAt := now.Add(-10 * time.Minute)
		state := deliveryState{
			delivery: deliveryRow{
				delivery:       mailworker.Delivery{ID: "20000000-0000-4000-8000-00000000000b", SendBy: now.Add(time.Hour)},
				status:         statusUncertain,
				uncertainSince: &uncertainAt,
				lastErrorCode:  "unexpected_custom_code",
				dbNow:          now,
			},
		}
		rep := state.report()
		if rep.LastErrorCode != "mail_unknown" {
			t.Fatalf("LastErrorCode = %q, want mail_unknown", rep.LastErrorCode)
		}
		populateDiagnostics(t.Context(), nil, state.delivery, Handler{
			Transport: stubRecoverTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
		}, &rep)
		if rep.ScopeMatches == nil || *rep.ScopeMatches {
			t.Fatalf("ScopeMatches = %v, want non-nil false for uncertain row with empty dedupe_scope", rep.ScopeMatches)
		}
		if rep.WithinDedupeWindow == nil || !*rep.WithinDedupeWindow {
			t.Fatalf("WithinDedupeWindow = %v, want non-nil true", rep.WithinDedupeWindow)
		}
	})
}
