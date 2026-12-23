package main

import (
	"errors"
	"testing"

	eventsrepair "example.com/backend/examples/invitations/events/repair"
	"example.com/backend/internal/platform/jetstream"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

func TestPublicationRepairConfig(t *testing.T) {
	var cfg eventsrepair.Config
	if err := recovery.Load("repair.yaml", &cfg); err != nil {
		t.Fatalf("load repair.yaml: %v", err)
	}
	if cfg.Postgres.Database != "invitations" || cfg.Postgres.User != "invitations_worker" ||
		cfg.JetStream.InboxPrefix != "_INBOX.invitations_recovery" ||
		cfg.Operator == "" || cfg.ApprovalFile == "" {
		t.Fatalf("unexpected repair.yaml config: %+v", cfg)
	}

	for _, tc := range []struct {
		err  error
		want string
	}{
		{recovery.ErrConfig, recovery.ErrConfig.Error()},
		{recovery.ErrUsage, "recovery_usage_invalid"},
		{recovery.ErrApproval, "recovery_approval_invalid"},
		{errors.Join(postgres.ErrCommitUnknown, errors.New("sensitive-sql-detail")), "publication_repair_commit_unknown"},
		{postgres.ErrConfig, recovery.ErrConfig.Error()},
		{jetstream.ErrConfig, recovery.ErrConfig.Error()},
		{eventsrepair.ErrAccess, eventsrepair.ErrAccess.Error()},
		{outboxrepair.ErrIneligible, outboxrepair.ErrIneligible.Error()},
		{outboxrepair.ErrHistory, outboxrepair.ErrHistory.Error()},
		{errors.New("sensitive-sql-detail"), "publication_repair_unavailable"},
	} {
		if got := publicError(tc.err).Error(); got != tc.want {
			t.Fatalf("publicError(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
