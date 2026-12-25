package migrate_test

import (
	"context"
	"errors"
	"testing"

	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

var _ migrate.RiverHook = jobsmigrate.River{}

func TestRiverApplyRejectsInvalidInputsAndPreservesContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := (jobsmigrate.River{}).Apply(canceled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply(canceled) = %v, want context.Canceled", err)
	}
	if err := (jobsmigrate.River{}).Apply(t.Context(), nil); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("Apply(nil pool) = %v, want ErrSources", err)
	}
}
