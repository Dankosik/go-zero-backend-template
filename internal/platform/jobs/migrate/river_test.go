package jobsmigrate_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/jobs/migrate"
	pgmigrate "example.com/backend/internal/platform/postgres/migrate"
)

func TestRiverApplyRejectsInvalidInputsAndPreservesContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := jobsmigrate.Apply(canceled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply(canceled) = %v, want context.Canceled", err)
	}
	if err := jobsmigrate.Apply(t.Context(), nil); !errors.Is(err, pgmigrate.ErrSources) {
		t.Fatalf("Apply(nil pool) = %v, want ErrSources", err)
	}
}
