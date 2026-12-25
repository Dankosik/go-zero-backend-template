package notes_test

import (
	"testing"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c notes.Config
	if err := local.Load("../../etc/notes.yaml", &c); err != nil {
		t.Fatalf("load notes.yaml: %v", err)
	}
	if c.Postgres == nil || c.Postgres.Database != "notes" || c.Cache == nil || c.Cache.User != "notes_display" || !c.TrustedClock {
		t.Fatalf("unexpected notes.yaml values: %+v", c)
	}
}
