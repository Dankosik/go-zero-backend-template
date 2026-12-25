//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/tests/fixtures/probe"
)

type httpLogEvent struct {
	Content      string `json:"content"`
	Status       int    `json:"status"`
	Code         string `json:"code"`
	CallerKind   string `json:"caller_kind"`
	AccessReason string `json:"access_reason"`
	OpRef        string `json:"op_ref"`
	OpOutcome    string `json:"op_outcome"`
}

func requireHTTPEvent(t *testing.T, logs string, want httpLogEvent) {
	t.Helper()
	for line := range strings.Lines(logs) {
		var got httpLogEvent
		if json.Unmarshal([]byte(line), &got) != nil || got.Content != "http request" {
			continue
		}
		if want.Status != 0 && got.Status != want.Status {
			continue
		}
		if want.Code != "" && got.Code != want.Code {
			continue
		}
		if want.CallerKind != "" && got.CallerKind != want.CallerKind {
			continue
		}
		if want.AccessReason != "" && got.AccessReason != want.AccessReason {
			continue
		}
		if want.OpRef != "" && got.OpRef != want.OpRef {
			continue
		}
		if want.OpOutcome != "" && got.OpOutcome != want.OpOutcome {
			continue
		}
		return
	}
	t.Fatalf("missing correlated http request event %+v in logs:\n%s", want, logs)
}

func requirePostgresOpEvent(t *testing.T, logs, opRef, phase, outcome string) {
	t.Helper()
	for line := range strings.Lines(logs) {
		var got struct {
			Content string `json:"content"`
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			OpRef   string `json:"op_ref"`
		}
		if json.Unmarshal([]byte(line), &got) == nil && got.Content == "invitations postgres" &&
			got.OpRef == opRef && got.Phase == phase && got.Outcome == outcome {
			return
		}
	}
	t.Fatalf("missing correlated postgres event op_ref=%s phase=%s outcome=%s in logs:\n%s", opRef, phase, outcome, logs)
}

type invitationEvent struct {
	Content      string `json:"content"`
	Phase        string `json:"phase"`
	Outcome      string `json:"outcome"`
	Cause        string `json:"cause"`
	Max          int    `json:"max"`
	Acquired     int    `json:"acquired"`
	Constructing int    `json:"constructing"`
	Idle         int    `json:"idle"`
	Canceled     int    `json:"canceled_acquires"`
}

func invitationDiagnostic(t *testing.T, logs, phase, outcome, cause string) invitationEvent {
	t.Helper()
	for line := range strings.Lines(logs) {
		var event invitationEvent
		if json.Unmarshal([]byte(line), &event) == nil && event.Content == "invitations postgres" &&
			event.Phase == phase && event.Outcome == outcome && event.Cause == cause && event.Max == 1 {
			return event
		}
	}
	t.Fatalf("missing one-slot pool diagnostic for %s/%s/%s", phase, outcome, cause)
	return invitationEvent{}
}

func checkAcquireTimeout(t *testing.T, logs string, acquired, constructing int) {
	t.Helper()
	event := invitationDiagnostic(t, logs, "acquire", "unavailable", "deadline")
	if event.Acquired != acquired || event.Constructing != constructing || event.Idle != 0 || event.Canceled < 1 {
		t.Fatalf("unexpected pool at acquisition deadline: acquired=%d constructing=%d idle=%d canceled=%d",
			event.Acquired, event.Constructing, event.Idle, event.Canceled)
	}
}

func (i *invitations) relayFault(t *testing.T, name string) string {
	t.Helper()
	client := i.startProbe(t, name)
	waitLog(t, client, "database endpoint ready")
	app := i.serveInvitations(t, "127.0.0.1:55432")
	result(t, client, name)
	stop(t, app)
	return i.output(t, app)
}

func (i *invitations) faults(t *testing.T) {
	t.Run("saturation", func(t *testing.T) {
		app := i.serveInvitations(t, "postgres.test:5432")
		i.probe(t, "TestInvitationsSaturation")
		stop(t, app)
		logs := i.output(t, app)
		checkAcquireTimeout(t, logs, 1, 0)
		invitationDiagnostic(t, logs, "write", "canceled", "canceled")
		invitationDiagnostic(t, logs, "rollback", "unavailable", "connection")
	})
	t.Run("delayedConnect", func(t *testing.T) {
		checkAcquireTimeout(t, i.relayFault(t, "TestInvitationsDelayedConnect"), 0, 1)
	})
	t.Run("delayedRead", func(t *testing.T) {
		invitationDiagnostic(t, i.relayFault(t, "TestInvitationsDelayedRead"), "read", "timeout", "deadline")
	})
	t.Run("term", func(t *testing.T) {
		app := i.serveInvitations(t, "postgres.test:5432")
		i.probe(t, "TestInvitationsTerm")
		expectExit(t, app, 0)
		var phases []string
		for line := range strings.SplitSeq(i.output(t, app), "\n") {
			if phase, ok := strings.CutPrefix(line, "invitations phase="); ok {
				phases = append(phases, phase)
			}
		}
		if !slices.Equal(phases, []string{"stopping", "users_done acquired=0", "postgres_closed", "trust_closed", "logger_closing"}) {
			t.Fatal("expected all leases returned before pool and logger shutdown")
		}
		if i.psql(t, "invitations", "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='invitations_app')") != "t" {
			t.Fatal("application session survived drain")
		}
	})
	if t.Run("commitLoss", func(t *testing.T) {
		logs := i.relayFault(t, "TestInvitationsCommitLoss")
		invitationDiagnostic(t, logs, "commit", "outcome_unknown", "deadline")
	}) {
		t.Run("recovery", func(t *testing.T) {
			app := i.serveInvitations(t, invitationDB)
			i.probe(t, "TestInvitationRecovery")
			stop(t, app)
			i.output(t, app)
		})
	}
	t.Run("markers", func(t *testing.T) {
		app := i.serveInvitations(t, "postgres.test:5432")
		i.probe(t, "TestInvitationsMarkers")
		stop(t, app)
		logs := i.output(t, app)
		invitationDiagnostic(t, logs, "write", "failed", "failed")
		invitationDiagnostic(t, logs, "write", "timeout", pgerrcode.QueryCanceled)
		if strings.Contains(logs, "discarded invitation fixture") || strings.Contains(logs, pgerrcode.RaiseException) {
			t.Fatal("unclassified driver error in application output")
		}
		server, err := exec.CommandContext(t.Context(), "docker", "logs", i.pg).CombinedOutput()
		if err != nil || !strings.Contains(string(server), "discarded invitation fixture") || strings.Contains(string(server), probe.Marker) {
			t.Fatal("expected only the fixed PostgreSQL diagnostic")
		}
	})
	t.Run("collectorOutage", func(t *testing.T) {
		client := i.startProbe(t, "TestInvitationsCollectorOutage")
		waitLog(t, client, "collector endpoint ready")
		telemetryCfg := parseInvitationsConfig(t, i.config)
		telemetryCfg.Telemetry = &invitationsTelemetryYAML{
			Enabled:          true,
			Endpoint:         "127.0.0.1:4318",
			CAFile:           "/config/ca.crt",
			SampleRatio:      1,
			ExportIntervalMs: 100,
		}
		write(t, i.scratch+"/invitations_app/service.yaml", marshalInvitationsConfig(t, telemetryCfg))
		app := i.start(t, "65532:65532", "/app", []string{
			"--pid", "container:" + i.network,
			"--mount", bind(i.scratch+"/api", "/app"),
			"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
			"--mount", bind(i.scratch+"/invitations_app", "/config"),
		}, i.runtime, "-f", "/config/service.yaml")
		result(t, client, "TestInvitationsCollectorOutage")
		expectExit(t, app, 0)
		logs := i.output(t, app)
		var phases []string
		for line := range strings.SplitSeq(logs, "\n") {
			if phase, ok := strings.CutPrefix(line, "invitations phase="); ok {
				phases = append(phases, phase)
			}
		}
		if !slices.Equal(phases, []string{"stopping", "users_done acquired=0", "postgres_closed", "trust_closed", "logger_closing"}) {
			t.Fatalf("unexpected shutdown phases during collector outage: %v", phases)
		}
		if !strings.Contains(logs, "telemetry delivery failed") {
			t.Fatal("expected redacted telemetry delivery failure diagnostic during collector outage")
		}
		ref := idempotency.Scope{
			TenantID:    "10000000-0000-4000-8000-000000000001",
			PrincipalID: "20000000-0000-4000-8000-000000000001",
			Operation:   "invitations.create",
			Key:         "30000000-0000-4000-8000-000000000003",
		}.Ref()
		requireHTTPEvent(t, logs, httpLogEvent{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: ref, OpOutcome: "created"})
		requireHTTPEvent(t, logs, httpLogEvent{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: ref, OpOutcome: "replayed"})
		requirePostgresOpEvent(t, logs, ref, "write", "ok")
		requirePostgresOpEvent(t, logs, ref, "commit", "ok")
		if i.psql(t, "invitations", "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='invitations_app')") != "t" {
			t.Fatal("application session survived collector-outage shutdown")
		}
	})
}
