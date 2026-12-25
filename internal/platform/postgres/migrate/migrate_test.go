package migrate_test

import (
	"context"
	"errors"
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres/migrate"
)

type stubRiver struct{}

func (stubRiver) Apply(context.Context, *pgxpool.Pool) error { return nil }

func TestMigrationRoles(t *testing.T) {
	baseFS := fstest.MapFS{
		"migrations/00001_init.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
	}
	riverFS := fstest.MapFS{
		"migrations/00001_init.sql":  &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
		"migrations/00002_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
	}

	for _, tc := range []struct {
		name      string
		roles     []string
		river     migrate.RiverHook
		fs        fstest.MapFS
		wantErr   bool
		wantFiles []string
	}{
		{"app_only", []string{"app"}, nil, baseFS, false, []string{"00001_init.sql"}},
		{"worker_only", []string{"worker"}, nil, baseFS, false, []string{"00001_init.sql"}},
		{"app_and_worker", []string{"app", "worker"}, nil, baseFS, false, []string{"00001_init.sql"}},
		{"worker_with_river", []string{"worker"}, stubRiver{}, riverFS, false, []string{"00001_init.sql", "00002_river.sql"}},
		{"app_and_worker_with_river", []string{"app", "worker"}, stubRiver{}, riverFS, false, []string{"00001_init.sql", "00002_river.sql"}},
		{"app_only_with_river_rejected", []string{"app"}, stubRiver{}, riverFS, true, nil},
		{"river_without_river_sql_rejected", []string{"worker"}, stubRiver{}, baseFS, true, nil},
		{"empty_roles_rejected", nil, nil, baseFS, true, nil},
		{"reversed_roles_rejected", []string{"worker", "app"}, nil, baseFS, true, nil},
		{"unknown_role_rejected", []string{"admin"}, nil, baseFS, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := (migrate.Options{
				Owner:      "orders",
				Roles:      tc.roles,
				Migrations: tc.fs,
				River:      tc.river,
			}).Plan()
			if tc.wantErr {
				if !errors.Is(err, migrate.ErrSources) {
					t.Fatalf("Plan() err = %v, want ErrSources", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Plan() unexpected err: %v", err)
			}
			if !slices.Equal(plan.Roles, tc.roles) || plan.River != (tc.river != nil) || !slices.Equal(plan.Files, tc.wantFiles) {
				t.Fatalf("Plan() = %+v", plan)
			}
		})
	}
}

func TestMigrationSourceValidationAndMerging(t *testing.T) {
	base := fstest.MapFS{
		"migrations/00001_first.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
	}
	extra := fstest.MapFS{
		"migrations/00002_second.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;\n")},
	}
	plan, err := (migrate.Options{
		Owner:           "orders",
		Roles:           []string{"app", "worker"},
		Migrations:      base,
		ExtraMigrations: []fs.FS{extra},
	}).Plan()
	if err != nil {
		t.Fatalf("merged Plan() failed: %v", err)
	}
	if !slices.Equal(plan.Files, []string{"00001_first.sql", "00002_second.sql"}) {
		t.Fatalf("merged files = %v", plan.Files)
	}

	direct := fstest.MapFS{
		"00001_direct.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
	}
	directPlan, err := (migrate.Options{
		Owner:      "orders",
		Roles:      []string{"app"},
		Migrations: direct,
	}).Plan()
	if err != nil || !slices.Equal(directPlan.Files, []string{"00001_direct.sql"}) {
		t.Fatalf("direct FS Plan() = (%+v, %v)", directPlan, err)
	}

	dup := fstest.MapFS{
		"migrations/00001_collision.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;\n")},
	}
	if _, err := (migrate.Options{
		Owner:           "orders",
		Roles:           []string{"app"},
		Migrations:      base,
		ExtraMigrations: []fs.FS{dup},
	}).Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("duplicate version err = %v, want ErrSources", err)
	}

	for _, tc := range []struct {
		name string
		fs   fstest.MapFS
	}{
		{"empty_fs", fstest.MapFS{}},
		{"bad_filename", fstest.MapFS{"0001_short.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}},
		{"zero_version", fstest.MapFS{"00000_zero.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}},
		{"empty_file", fstest.MapFS{"00001_empty.sql": &fstest.MapFile{Data: nil}}},
		{"nested_dir", fstest.MapFS{"00001_ok.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}, "sub/00002_bad.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := (migrate.Options{
				Owner:      "orders",
				Roles:      []string{"app"},
				Migrations: tc.fs,
			}).Plan(); !errors.Is(err, migrate.ErrSources) {
				t.Fatalf("Plan(%s) err = %v, want ErrSources", tc.name, err)
			}
		})
	}

	if _, err := (migrate.Options{Owner: "orders", Roles: []string{"app"}}).Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("Plan(nil FS) err = %v, want ErrSources", err)
	}
}
