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
	var cfg reconcile.CommandConfig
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
		name string
		opts reconcile.RunOptions
	}{
		{"empty_file", reconcile.RunOptions{Window: time.Second}},
		{"negative_window", reconcile.RunOptions{ConfigFile: "reconcile.yaml", Window: -time.Second}},
		{"blank_generation", reconcile.RunOptions{ConfigFile: blankGen, Window: time.Second}},
		{"padded_generation", reconcile.RunOptions{ConfigFile: paddedGen, Window: time.Second}},
		{"padded_consumer", reconcile.RunOptions{ConfigFile: paddedConsumer, Window: time.Second}},
		{"unknown_yaml_field", reconcile.RunOptions{ConfigFile: unknownField, Window: time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := reconcile.RunCommand(t.Context(), command, tc.opts); !errors.Is(err, reconcile.ErrSubscription) {
				t.Fatalf("RunCommand(%s) = %v, want reconcile.ErrSubscription", tc.name, err)
			}
		})
	}
	if !command.CheckAccess {
		t.Fatal("command.CheckAccess must be enabled")
	}
	if err := command.CheckPool(t.Context(), nil); !errors.Is(err, errAccess) {
		t.Fatalf("command.CheckPool(nil) = %v, want errAccess", err)
	}
}
