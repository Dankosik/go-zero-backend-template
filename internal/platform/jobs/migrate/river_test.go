package migrate_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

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

func TestRiverApplyRejectsInvalidInputsAndPreservesContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := (jobsmigrate.River{}).Apply(canceled, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply(canceled) = %v, want context.Canceled", err)
	}
	validRelease := &migrate.RiverRelease{Line: "main", Target: 8}
	if err := (jobsmigrate.River{}).Apply(t.Context(), nil, validRelease); !errors.Is(err, migrate.ErrBundle) {
		t.Fatalf("Apply(nil pool) = %v, want ErrBundle", err)
	}
	if err := (jobsmigrate.River{}).Apply(t.Context(), &pgxpool.Pool{}, nil); !errors.Is(err, migrate.ErrBundle) {
		t.Fatalf("Apply(nil release) = %v, want ErrBundle", err)
	}
	if err := (jobsmigrate.River{}).Apply(t.Context(), &pgxpool.Pool{}, &migrate.RiverRelease{Line: "main", Target: 0}); !errors.Is(err, migrate.ErrBundle) {
		t.Fatalf("Apply(target=0) = %v, want ErrBundle", err)
	}
	if err := (jobsmigrate.River{}).Apply(t.Context(), &pgxpool.Pool{}, &migrate.RiverRelease{Line: "main", Target: -1}); !errors.Is(err, migrate.ErrBundle) {
		t.Fatalf("Apply(target=-1) = %v, want ErrBundle", err)
	}
}

func TestRiverVerifyRejectsInvalidInputsAndPreservesContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	validProfile := migrate.Profile{
		Roles: []string{"worker"},
		River: &migrate.RiverRelease{Line: "main", Target: 8},
	}
	if err := (jobsmigrate.River{}).Verify(canceled, nil, validProfile, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("Verify(canceled) = %v, want context.Canceled", err)
	}
	if err := (jobsmigrate.River{}).Verify(t.Context(), nil, validProfile, true); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("Verify(nil tx) = %v, want ErrHistory", err)
	}
	if err := (jobsmigrate.River{}).Verify(t.Context(), &sql.Tx{}, migrate.Profile{Roles: []string{"worker"}}, true); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("Verify(nil River) = %v, want ErrHistory", err)
	}
	if err := (jobsmigrate.River{}).Verify(t.Context(), &sql.Tx{}, migrate.Profile{Roles: []string{"worker"}, River: &migrate.RiverRelease{Line: "main", Target: 0}}, true); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("Verify(target=0) = %v, want ErrHistory", err)
	}
	for _, roles := range [][]string{nil, {}, {"app"}, {"worker", "app"}, {"worker", "extra"}} {
		p := migrate.Profile{Roles: roles, River: &migrate.RiverRelease{Line: "main", Target: 8}}
		if err := (jobsmigrate.River{}).Verify(t.Context(), &sql.Tx{}, p, true); !errors.Is(err, migrate.ErrHistory) {
			t.Fatalf("Verify(roles=%v) = %v, want ErrHistory", roles, err)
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
