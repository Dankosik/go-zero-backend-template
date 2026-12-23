package repair_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	eventsrepair "example.com/backend/examples/invitations/events/repair"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/recovery"
)

func TestRepairConfigAndApproval(t *testing.T) {
	dir := t.TempDir()
	valid := eventsrepair.Approval{
		ID:               uuid.Must(uuid.NewV7()).String(),
		JobID:            7,
		EventID:          uuid.Must(uuid.NewV7()).String(),
		State:            "discarded",
		Attempt:          1,
		Actor:            "ops-invitations",
		Action:           eventsrepair.ActionRetry,
		Reason:           "river exhausted during broker outage",
		DependentOutcome: "mail subscriber idle and duplicate-safe",
	}
	writeApproval := func(name string, content []byte, mode os.FileMode) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, content, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	rawValid, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	validPath := writeApproval("valid.json", rawValid, 0o600)
	got, err := eventsrepair.LoadApproval(eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: validPath})
	if err != nil || got != valid {
		t.Fatalf("LoadApproval valid = (%+v, %v), want %+v", got, err, valid)
	}

	inspectApproval := valid
	inspectApproval.Action = eventsrepair.ActionInspect
	inspectApproval.DependentOutcome = ""
	rawInspect, err := json.Marshal(inspectApproval)
	if err != nil {
		t.Fatal(err)
	}
	inspectPath := writeApproval("inspect.json", rawInspect, 0o600)
	if _, err := eventsrepair.LoadApproval(eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: inspectPath}); err != nil {
		t.Fatalf("LoadApproval inspect without dependent_outcome = %v", err)
	}

	worldReadable := writeApproval("world.json", rawValid, 0o644)
	unknownField := writeApproval("unknown.json", []byte(`{"approval_id":"`+valid.ID+`","job_id":7,"event_id":"`+valid.EventID+`","state":"discarded","attempt":1,"actor":"ops-invitations","action":"inspect","reason":"ok","extra":true}`), 0o600)
	trailingData := writeApproval("trailing.json", append(append([]byte(nil), rawValid...), []byte(" {}")...), 0o600)

	for _, tc := range []struct {
		name string
		cfg  eventsrepair.Config
		mod  func(*eventsrepair.Approval)
	}{
		{name: "missing_file", cfg: eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: filepath.Join(dir, "nope.json")}},
		{name: "world_readable", cfg: eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: worldReadable}},
		{name: "directory", cfg: eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: dir}},
		{name: "unknown_field", cfg: eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: unknownField}},
		{name: "trailing_json", cfg: eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: trailingData}},
		{name: "operator_mismatch", cfg: eventsrepair.Config{Operator: "other-operator", ApprovalFile: validPath}},
		{name: "nil_approval_id", mod: func(a *eventsrepair.Approval) { a.ID = uuid.Nil.String() }},
		{name: "non_positive_job_id", mod: func(a *eventsrepair.Approval) { a.JobID = 0 }},
		{name: "non_v7_event_id", mod: func(a *eventsrepair.Approval) { a.EventID = uuid.NewString() }},
		{name: "invalid_state", mod: func(a *eventsrepair.Approval) { a.State = "running" }},
		{name: "negative_attempt", mod: func(a *eventsrepair.Approval) { a.Attempt = -1 }},
		{name: "blank_reason", mod: func(a *eventsrepair.Approval) { a.Reason = "   " }},
		{name: "invalid_action", mod: func(a *eventsrepair.Approval) { a.Action = "cancel" }},
		{name: "retry_without_dependent_outcome", mod: func(a *eventsrepair.Approval) { a.DependentOutcome = "   " }},
		{name: "dispose_without_dependent_outcome", mod: func(a *eventsrepair.Approval) { a.Action = eventsrepair.ActionDispose; a.DependentOutcome = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			if tc.mod != nil {
				a := valid
				tc.mod(&a)
				b, err := json.Marshal(a)
				if err != nil {
					t.Fatal(err)
				}
				cfg = eventsrepair.Config{Operator: "ops-invitations", ApprovalFile: writeApproval(tc.name+".json", b, 0o600)}
			}
			want := recovery.ErrApproval
			if tc.mod != nil {
				want = outboxrepair.ErrIneligible
			}
			if _, err := eventsrepair.LoadApproval(cfg); !errors.Is(err, want) {
				t.Fatalf("LoadApproval(%s) = %v, want %v", tc.name, err, want)
			}
		})
	}

	t.Run("history_completeness", func(t *testing.T) {
		t0 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
		t1 := t0.Add(time.Minute)
		t2 := t1.Add(time.Minute)

		for _, tc := range []struct {
			name       string
			evidence   outboxrepair.Evidence
			attempt    int
			hadAttempt bool
			earliest   *time.Time
			want       bool
		}{
			{"empty_intact_attempt1", outboxrepair.Evidence{Created: t0, First: 0, Last: 0}, 1, true, &t1, true},
			{"seq1_intact_attempt1", outboxrepair.Evidence{Created: t0, First: 1, Last: 5}, 1, true, &t1, true},
			{"cancelled_never_attempted_intact", outboxrepair.Evidence{Created: t2, First: 1, Last: 3}, 0, false, &t1, true},
			{"soft_stopped_attempt0_recreated_stream", outboxrepair.Evidence{Created: t2, First: 0, Last: 0}, 0, true, &t1, false},
			{"soft_stopped_attempt0_intact", outboxrepair.Evidence{Created: t0, First: 1, Last: 2}, 0, true, &t1, true},
			{"expired_prefix_first_gt_1", outboxrepair.Evidence{Created: t0, First: 2, Last: 5}, 1, true, &t1, false},
			{"purged_all_first_gt_last", outboxrepair.Evidence{Created: t0, First: 6, Last: 5}, 1, true, &t1, false},
			{"inconsistent_first0_last_gt_0", outboxrepair.Evidence{Created: t0, First: 0, Last: 2}, 1, true, &t1, false},
			{"recreated_stream_after_attempt", outboxrepair.Evidence{Created: t2, First: 0, Last: 0}, 1, true, &t1, false},
			{"recreated_stream_nonempty_after_attempt", outboxrepair.Evidence{Created: t2, First: 1, Last: 2}, 2, true, &t1, false},
			{"attempt_gt_0_missing_timestamp", outboxrepair.Evidence{Created: t0, First: 1, Last: 2}, 1, true, nil, false},
			{"cancelled_attempt0_truncated_history", outboxrepair.Evidence{Created: t0, First: 2, Last: 5}, 0, false, nil, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if got := eventsrepair.HistoryComplete(tc.evidence, tc.attempt, tc.hadAttempt, tc.earliest); got != tc.want {
					t.Fatalf("HistoryComplete(%s) = %v, want %v", tc.name, got, tc.want)
				}
			})
		}
	})
}
