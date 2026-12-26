package migrate_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres/migrate"
)

type stalledSources struct{ fs.FS }

func (stalledSources) ReadDir(string) ([]fs.DirEntry, error) {
	time.Sleep(35 * time.Second)
	return nil, fs.ErrInvalid
}

func TestMigrationCommandDeadline(t *testing.T) {
	if os.Getenv("TEST_MIGRATION_DEADLINE") == "1" {
		os.Args = os.Args[:1]
		synctest.Test(t, func(*testing.T) {
			migrate.Options{
				Owner: "orders", Roles: []string{"app"},
				Base: migrate.Input{FS: stalledSources{}},
			}.Main()
		})
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMigrationCommandDeadline$")
	cmd.Env = append(os.Environ(), "TEST_MIGRATION_DEADLINE=1")
	output, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || string(output) != "migration_timeout\n" {
		t.Fatalf("watchdog exit = %v, output = %q", err, output)
	}
}

func noopRiver(context.Context, *pgxpool.Pool) error { return nil }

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
		river     func(context.Context, *pgxpool.Pool) error
		fs        fstest.MapFS
		wantErr   string
		wantFiles []string
	}{
		{"app_only", []string{"app"}, nil, baseFS, "", []string{"00001_init.sql"}},
		{"worker_only", []string{"worker"}, nil, baseFS, "", []string{"00001_init.sql"}},
		{"app_and_worker", []string{"app", "worker"}, nil, baseFS, "", []string{"00001_init.sql"}},
		{"worker_with_river", []string{"worker"}, noopRiver, riverFS, "", []string{"00001_init.sql", "00002_river.sql"}},
		{"app_and_worker_with_river", []string{"app", "worker"}, noopRiver, riverFS, "", []string{"00001_init.sql", "00002_river.sql"}},
		{"app_only_with_river_rejected", []string{"app"}, noopRiver, riverFS, "invalid Roles", nil},
		{"river_without_river_sql_rejected", []string{"worker"}, noopRiver, baseFS, "missing *_river.sql migration", nil},
		{"empty_roles_rejected", nil, nil, baseFS, "invalid Roles", nil},
		{"reversed_roles_rejected", []string{"worker", "app"}, nil, baseFS, "invalid Roles", nil},
		{"unknown_role_rejected", []string{"admin"}, nil, baseFS, "invalid Roles", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := (migrate.Options{
				Owner: "orders",
				Roles: tc.roles,
				Base:  migrate.Input{FS: tc.fs},
				River: tc.river,
			}).Plan()
			if tc.wantErr != "" {
				if !errors.Is(err, migrate.ErrSources) || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Plan() err = %v, want ErrSources with %q", err, tc.wantErr)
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
		"migrations/00002_second.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;\n")},
	}
	extra := fstest.MapFS{
		"migrations/00001_first.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
	}
	plan, err := (migrate.Options{
		Owner: "orders",
		Roles: []string{"app", "worker"},
		Base:  migrate.Input{FS: base},
		Extra: []migrate.Input{{FS: extra}},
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
		Owner: "orders",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: direct},
	}).Plan()
	if err != nil || !slices.Equal(directPlan.Files, []string{"00001_direct.sql"}) {
		t.Fatalf("direct FS Plan() = (%+v, %v)", directPlan, err)
	}

	dup := fstest.MapFS{
		"migrations/00002_collision.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;\n")},
	}
	_, err = (migrate.Options{
		Owner: "orders",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: base},
		Extra: []migrate.Input{{FS: dup}},
	}).Plan()
	if !errors.Is(err, migrate.ErrSources) || !strings.Contains(err.Error(), "duplicate version 00002") ||
		!strings.Contains(err.Error(), "00002_second.sql") || !strings.Contains(err.Error(), "00002_collision.sql") {
		t.Fatalf("duplicate version err = %v, want ErrSources with version 00002 and both filenames", err)
	}

	const unsafeName = "redaction-canary\nsecret.sql"
	dir := t.TempDir()
	if err := os.Symlink(filepath.Join(dir, unsafeName), filepath.Join(dir, "00001_unreadable.sql")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		fs   fs.FS
		want string
	}{
		{"empty_fs", fstest.MapFS{}, "no migration files"},
		{"bad_filename", fstest.MapFS{unsafeName: &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}, "invalid migration entry"},
		{"zero_version", fstest.MapFS{"00000_zero.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}, "invalid version 00000"},
		{"empty_file", fstest.MapFS{"00001_empty.sql": &fstest.MapFile{}}, "empty migration file 00001_empty.sql"},
		{"unreadable_file", os.DirFS(dir), "read migration file 00001_unreadable.sql"},
		{"nested_dir", fstest.MapFS{"00001_ok.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}, "sub/00002_bad.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")}}, "invalid migration entry"},
		{"duplicate_in_base", fstest.MapFS{
			"00001_first.sql":     &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;\n")},
			"00001_collision.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;\n")},
		}, "duplicate version 00001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := (migrate.Options{
				Owner: "orders",
				Roles: []string{"app"},
				Base:  migrate.Input{FS: tc.fs},
			}).Plan()
			if !errors.Is(err, migrate.ErrSources) {
				t.Fatalf("Plan(%s) err = %v, want ErrSources", tc.name, err)
			}
			if detail := err.Error(); !strings.Contains(detail, "Base: "+tc.want) || strings.Contains(detail, "redaction-canary") || strings.Contains(detail, dir) {
				t.Fatalf("Plan(%s) err = %q, want safe Base diagnostic with %q", tc.name, detail, tc.want)
			}
			if _, ok := errors.AsType[*fs.PathError](err); ok {
				t.Fatal("diagnostic exposed a filesystem path error")
			}
		})
	}

	if _, err := (migrate.Options{Owner: "orders", Roles: []string{"app"}}).Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("Plan(nil FS) err = %v, want ErrSources", err)
	}
	if _, err := (migrate.Options{
		Owner: "orders",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: base},
		Extra: []migrate.Input{{FS: extra}, {VerifySQL: "SELECT true"}},
	}).Plan(); !errors.Is(err, migrate.ErrSources) || !strings.Contains(err.Error(), "Extra[1]: missing migration filesystem") {
		t.Fatalf("Plan(extra with nil FS) err = %v, want ErrSources for Extra[1]", err)
	}
}
