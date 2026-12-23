package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/postgres"
)

func TestRegistrationChecksNamesBeforePostgres(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  string
		want error
	}{
		{"consumer", `{"LogicalConsumer":"inv ","Durable":"D","Generation":"g1"}`, reconcile.ErrSubscription},
		{"durable", `{"LogicalConsumer":"inv","Durable":" D","Generation":"g1"}`, reconcile.ErrSubscription},
		{"generation", `{"LogicalConsumer":"inv","Durable":"D","Generation":"g1\t"}`, reconcile.ErrSubscription},
		{"valid", `{"LogicalConsumer":"inv","Durable":"D","Generation":"g1"}`, postgres.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reconcile.json")
			if err := os.WriteFile(path, []byte(tc.cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := run(t.Context(), path, true, 1, 0); !errors.Is(err, tc.want) {
				t.Fatalf("register = %v, want %v", err, tc.want)
			}
		})
	}
}
