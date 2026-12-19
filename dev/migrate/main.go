package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing/fstest"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/internal/platform/postgres"
)

var errSources = errors.New("migration_sources")

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "migration_usage")
		os.Exit(2)
	}
	watchdog := time.AfterFunc(35*time.Second, func() {
		fmt.Fprintln(os.Stderr, "migration_timeout")
		os.Exit(1)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	applied, err := migrate(ctx, os.Args[1])
	cancel()
	watchdog.Stop()
	if err != nil {
		code := "migration_failed"
		switch {
		case errors.Is(err, postgres.ErrConfig):
			code = "postgres_config"
		case errors.Is(err, postgres.ErrTarget):
			code = "postgres_target"
		case errors.Is(err, errSources):
			code = "migration_sources"
		case errors.Is(err, context.DeadlineExceeded):
			code = "migration_timeout"
		}
		fmt.Fprintln(os.Stderr, code)
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied)
}

func migrate(ctx context.Context, owner string) (applied int, err error) {
	db, err := postgres.NewMigrationDB(ctx, owner, postgres.Config{
		Address:      os.Getenv("DATA_ADDRESS"),
		Database:     owner,
		User:         owner + "_migrator",
		PasswordFile: os.Getenv("DATA_PASSWORD_FILE"),
		CAFile:       os.Getenv("DATA_CA_FILE"),
		MaxConns:     1,
	})
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	files, err := migrationFiles(owner)
	if err != nil {
		return 0, err
	}
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithTableName("migrations.goose_db_version"),
		goose.WithSessionLocker(locker))
	if err != nil || len(provider.ListSources()) != len(files) {
		return 0, errSources
	}
	if _, err := provider.GetDBVersion(ctx); err != nil {
		return 0, err
	}
	results, err := provider.Up(ctx)
	return len(results), err
}

func migrationFiles(owner string) (files fstest.MapFS, err error) {
	var dir string
	for _, part := range []string{"services", owner, "migrations"} {
		dir = filepath.Join(dir, part)
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			return nil, errSources
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, errSources
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil || len(entries) == 0 {
		return nil, errSources
	}
	files = make(fstest.MapFS, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || filepath.Ext(name) != ".sql" {
			return nil, errSources
		}
		data, err := root.ReadFile(name)
		if err != nil || !validAnnotations(data) {
			return nil, errSources
		}
		files[name] = &fstest.MapFile{Data: data}
	}
	return files, nil
}

func validAnnotations(data []byte) bool {
	for line := range bytes.Lines(data) {
		text := strings.TrimSpace(string(line))
		if strings.HasPrefix(text, "--") && strings.Contains(text, "+goose") {
			switch text {
			case "-- +goose Up", "-- +goose Down", "-- +goose StatementBegin", "-- +goose StatementEnd":
			default:
				return false
			}
		}
	}
	return true
}
