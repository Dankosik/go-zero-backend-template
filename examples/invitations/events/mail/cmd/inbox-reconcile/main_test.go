package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/recovery"
)

func TestReconcileCommandValidation(t *testing.T) {
	var cfg config
	if err := recovery.Load("reconcile.yaml", &cfg); err != nil {
		t.Fatalf("load reconcile.yaml: %v", err)
	}
	if cfg.Postgres.Database != "mail" || cfg.Postgres.User != "mail_worker" ||
		cfg.LogicalConsumer != "mail.invitation_created" || cfg.Durable != "MAIL_INVITATION_CREATED" ||
		cfg.Generation != "g1" || cfg.JetStream.InboxPrefix != "_INBOX.mail_recovery" {
		t.Fatalf("unexpected reconcile.yaml config: %+v", cfg)
	}

	dir := t.TempDir()
	blankGen := filepath.Join(dir, "blank-gen.yaml")
	if err := os.WriteFile(blankGen, []byte("LogicalConsumer: mail.invitation_created\nDurable: MAIL_INVITATION_CREATED\nGeneration: \"   \"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	paddedGen := filepath.Join(dir, "padded-gen.yaml")
	if err := os.WriteFile(paddedGen, []byte("LogicalConsumer: mail.invitation_created\nDurable: MAIL_INVITATION_CREATED\nGeneration: \" g1 \"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	paddedConsumer := filepath.Join(dir, "padded-consumer.yaml")
	if err := os.WriteFile(paddedConsumer, []byte("LogicalConsumer: \" mail.invitation_created \"\nDurable: MAIL_INVITATION_CREATED\nGeneration: g1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	unknownField := filepath.Join(dir, "unknown.yaml")
	if err := os.WriteFile(unknownField, []byte("LogicalConsumer: mail.invitation_created\nDurable: MAIL_INVITATION_CREATED\nGeneration: g1\nExtra: nope\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		file     string
		register bool
		start    uint64
		window   time.Duration
	}{
		{"empty_file", "", false, 0, time.Second},
		{"init_without_start", "reconcile.yaml", true, 0, time.Second},
		{"start_without_init", "reconcile.yaml", false, 1, time.Second},
		{"negative_window", "reconcile.yaml", false, 0, -time.Second},
		{"blank_generation", blankGen, false, 0, time.Second},
		{"padded_generation", paddedGen, false, 0, time.Second},
		{"padded_consumer", paddedConsumer, false, 0, time.Second},
		{"unknown_yaml_field", unknownField, false, 0, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := run(t.Context(), tc.file, tc.register, tc.start, tc.window); !errors.Is(err, reconcile.ErrSubscription) {
				t.Fatalf("run(%s) = %v, want reconcile.ErrSubscription", tc.name, err)
			}
		})
	}
	if err := checkReconcileAccess(t.Context(), nil); !errors.Is(err, errAccess) {
		t.Fatalf("checkReconcileAccess(nil) = %v, want errAccess", err)
	}
}
