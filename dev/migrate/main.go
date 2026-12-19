package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing/fstest"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/internal/platform/postgres"
)

var errSources = errors.New("migration_sources")

func main() {
	if len(os.Args) != 2 && len(os.Args) != 6 {
		fmt.Fprintln(os.Stderr, "migration_usage")
		os.Exit(2)
	}
	watchdog := time.AfterFunc(35*time.Second, func() {
		fmt.Fprintln(os.Stderr, "migration_timeout")
		os.Exit(1)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	applied, err := migrate(ctx, os.Args[1], os.Args[2:])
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
		case errors.Is(err, errBundle):
			code = "migration_bundle"
		case errors.Is(err, errHistory):
			code = "migration_history"
		case errors.Is(err, errPostconditions):
			code = "migration_postconditions"
		case errors.Is(err, errSession):
			code = "migration_session"
		case errors.Is(err, context.DeadlineExceeded):
			code = "migration_timeout"
		}
		fmt.Fprintln(os.Stderr, code)
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied)
}

func migrate(ctx context.Context, owner string, args []string) (applied int, err error) {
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
	sources, err := catalog(files)
	if err != nil {
		return 0, err
	}
	release, checkSQL, err := admission(owner, sources, args)
	if err != nil {
		return 0, err
	}
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, err
	}
	guard := &releaseLock{SessionLocker: locker, files: sources, release: release}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithTableName("migrations.goose_db_version"),
		goose.WithSessionLocker(guard))
	if err != nil || len(provider.ListSources()) != len(files) {
		return 0, errSources
	}
	for i, entry := range provider.ListSources() {
		if entry.Path != sources[i].Name || entry.Version != sources[i].Version {
			return 0, errSources
		}
	}
	if _, err := provider.GetDBVersion(ctx); err != nil {
		return 0, err
	}
	results, err := provider.Up(ctx)
	if err != nil {
		return 0, err
	}
	for _, result := range results {
		if result.Empty {
			return 0, errSources
		}
	}
	return len(results), guard.verify(ctx, db, checkSQL)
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

var (
	transactionSQL = regexp.MustCompile(`(?i)(^|;)\s*(begin|commit|end|rollback|abort|start\s+transaction|prepare\s+transaction|savepoint|release|set\s+transaction)\b`)
	indexSQL       = regexp.MustCompile(`(?is)^create\s+(unique\s+)?index\s+concurrently\s+[^;]+;\s*$`)
)

func validAnnotations(data []byte) bool {
	up, down, concurrent := false, false, false
	var body strings.Builder
	for line := range bytes.Lines(data) {
		text := strings.TrimSpace(string(line))
		if strings.HasPrefix(text, "--") && strings.Contains(strings.ToLower(text), "+goose") {
			switch text {
			case "-- +goose Up":
				if up {
					return false
				}
				up = true
			case "-- +goose Down":
				if !up || down {
					return false
				}
				down = true
			case "-- +goose NO TRANSACTION":
				if up || concurrent {
					return false
				}
				concurrent = true
			case "-- +goose StatementBegin", "-- +goose StatementEnd":
				if !up || concurrent {
					return false
				}
			default:
				return false
			}
		}
		if text == "" || strings.HasPrefix(text, "--") {
			continue
		}
		if !up || strings.Contains(text, "/*") {
			return false
		}
		if !down {
			body.WriteString(text)
			body.WriteByte('\n')
		}
	}
	sql := strings.TrimSpace(body.String())
	return up && strings.HasSuffix(sql, ";") && strings.Trim(sql, "; \t\r\n") != "" && !transactionSQL.MatchString(sql) && (!concurrent || indexSQL.MatchString(sql))
}
