package migrate_test

import (
	"context"
	"errors"
	"testing"

	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

var _ migrate.RiverHook = jobsmigrate.River{}

func TestRiverPlan(t *testing.T) {
	r, err := (jobsmigrate.River{}).Plan()
	if err != nil {
		t.Fatal(err)
	}
	if r.Line != "main" || r.Module == "" || r.Target <= 0 || len(r.Files) != r.Target {
		t.Fatalf("unexpected River plan: line=%q module=%q target=%d files=%d", r.Line, r.Module, r.Target, len(r.Files))
	}
	for i, f := range r.Files {
		if f.Version != int64(i+1) || f.SHA256 == "" {
			t.Fatalf("file[%d] = %+v, want version %d with SHA256", i, f, i+1)
		}
	}
}

func TestVerifyPostconditionsPreservesCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := (jobsmigrate.River{}).VerifyPostconditions(ctx, nil, migrate.Profile{Roles: []string{"worker"}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifyPostconditions(canceled) = %v, want context.Canceled", err)
	}
	for _, roles := range [][]string{nil, {}, {"app"}, {"worker", "app"}, {"worker", "extra"}} {
		if err := (jobsmigrate.River{}).VerifyPostconditions(t.Context(), nil, migrate.Profile{Roles: roles}); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("VerifyPostconditions(%v) = %v, want ErrPostconditions", roles, err)
		}
	}
}
