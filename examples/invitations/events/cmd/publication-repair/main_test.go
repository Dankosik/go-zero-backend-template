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
		{postgres.ErrConfig, recovery.ErrConfig.Error()},
		{jetstream.ErrConfig, recovery.ErrConfig.Error()},
		{eventsrepair.ErrAccess, eventsrepair.ErrAccess.Error()},
		{outboxrepair.ErrIneligible, outboxrepair.ErrIneligible.Error()},
		{outboxrepair.ErrHistory, outboxrepair.ErrHistory.Error()},
		{errors.New("sensitive-sql-detail"), "publication_repair_unavailable"},
	} {
		if got := errorReason(tc.err); got != tc.want {
			t.Fatalf("errorReason(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
