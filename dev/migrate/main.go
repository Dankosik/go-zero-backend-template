package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/internal/platform/postgres"
)

var (
	errSources = errors.New("migration_sources")
	fileName   = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)
	river      *riverBackend
)

type riverBackend struct {
	plan   func() (*riverRelease, error)
	apply  func(context.Context, *pgxpool.Pool, *riverRelease) error
	verify func(context.Context, *sql.Tx, Profile, bool) error
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "--plan" {
		p, err := localProfile(os.Args[2])
		if err != nil || json.MarshalWrite(os.Stdout, p) != nil {
			fmt.Fprintln(os.Stderr, "migration_bundle")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "--check" {
		data, err := io.ReadAll(os.Stdin)
		if _, ok := validateUp(data); err != nil || !ok {
			fmt.Fprintln(os.Stderr, "migration_sources")
			os.Exit(1)
		}
		return
	}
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
		case errors.Is(err, errSession):
			code = "migration_session"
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
		case errors.Is(err, context.DeadlineExceeded):
			code = "migration_timeout"
		}
		fmt.Fprintln(os.Stderr, code)
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied)
}

func migrate(ctx context.Context, owner string, args []string) (applied int, err error) {
	pool, err := postgres.NewMigrationPool(ctx, owner, postgres.Config{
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
	defer pool.Close()
	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()
	files, sources, err := migrationFiles(owner)
	if err != nil {
		return 0, err
	}
	var profile Profile
	release, checkSQL, err := profile.admission(owner, sources, args)
	if err != nil {
		return 0, err
	}
	if profile.River != nil && !slices.ContainsFunc(sources, func(file source) bool {
		return strings.HasSuffix(file.Name, "_river.sql")
	}) {
		return 0, errSources
	}
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, err
	}
	guard := &releaseLock{SessionLocker: locker, profile: profile, files: sources, release: release, indexes: make(map[int64]string)}
	for _, file := range sources {
		index, ok := validateUp(files[file.Name].Data)
		if !ok {
			return 0, errSources
		}
		if index != "" {
			guard.indexes[file.Version] = index
		}
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithTableName(journalTable),
		goose.WithSessionLocker(guard))
	if err != nil {
		return 0, errSources
	}
	listed := provider.ListSources()
	if len(listed) != len(sources) {
		return 0, errSources
	}
	for i, entry := range listed {
		if entry.Path != sources[i].Name || entry.Version != sources[i].Version {
			return 0, errSources
		}
	}
	if err := guard.begin(ctx, db); err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, guard.end(ctx, db)) }()
	if profile.River != nil {
		if err := river.apply(ctx, pool, profile.River); err != nil {
			return 0, err
		}
	}
	if _, err := provider.GetDBVersion(ctx); err != nil {
		return 0, err
	}
	for {
		result, err := provider.UpByOne(ctx)
		if err == goose.ErrNoNextVersion {
			break
		}
		if err != nil {
			return applied, err
		}
		if result.Empty {
			return applied, errSources
		}
		applied++
	}
	return applied, guard.verify(ctx, db, checkSQL)
}

func migrationFiles(owner string) (files fstest.MapFS, sources []source, err error) {
	var dir string
	for _, part := range []string{"services", owner, "migrations"} {
		dir = filepath.Join(dir, part)
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			return nil, nil, errSources
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, errSources
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil || len(entries) == 0 {
		return nil, nil, errSources
	}
	files = make(fstest.MapFS, len(entries))
	sources = make([]source, len(entries))
	var previous int64
	for i, entry := range entries {
		name := entry.Name()
		match := fileName.FindStringSubmatch(name)
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || match == nil {
			return nil, nil, errSources
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version <= previous {
			return nil, nil, errSources
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, nil, errSources
		}
		files[name] = &fstest.MapFile{Data: data}
		sources[i] = source{version, name, digest(data)}
		previous = version
	}
	return files, sources, nil
}

var (
	transactionSQL = regexp.MustCompile(`(?i)(^|;)(?:\s|--[^\n]*\n)*(begin|commit|end|rollback|abort|start\s+transaction|prepare\s+transaction|savepoint|release|set\s+transaction)\b`)
	indexSQL       = regexp.MustCompile(`(?is)^create\s+(?:unique\s+)?index\s+concurrently\s+(?:if\s+not\s+exists\s+)?([a-z][a-z0-9_]{0,62})\s+on\s+app\.[a-z][a-z0-9_]*\s*[^;]+;\s*$`)
)

func validateUp(data []byte) (string, bool) {
	var up, down, concurrent, block bool
	var body strings.Builder
	for line := range bytes.Lines(data) {
		text := strings.TrimSpace(string(line))
		if strings.HasPrefix(text, "--") && strings.Contains(strings.ToLower(text), "+goose") {
			if !bytes.HasPrefix(line, []byte("--")) {
				return "", false
			}
			switch text {
			case "-- +goose Up":
				if up {
					return "", false
				}
				up = true
			case "-- +goose Down":
				if !up || down || block {
					return "", false
				}
				down = true
			case "-- +goose NO TRANSACTION":
				if up || concurrent {
					return "", false
				}
				concurrent = true
			case "-- +goose StatementBegin", "-- +goose StatementEnd":
				if !up || concurrent || block == strings.HasSuffix(text, "Begin") {
					return "", false
				}
				block = !block
			default:
				return "", false
			}
		}
		if text == "" || strings.HasPrefix(text, "--") {
			continue
		}
		if !up || strings.Contains(text, "/*") || strings.Contains(strings.ToLower(text), "+goose") {
			return "", false
		}
		if !down {
			body.WriteString(text)
			body.WriteByte('\n')
		}
	}
	sql := strings.TrimSpace(body.String())
	if !up || block || !strings.HasSuffix(sql, ";") || strings.Trim(sql, "; \t\r\n") == "" || transactionSQL.MatchString(sql) {
		return "", false
	}
	if concurrent {
		m := indexSQL.FindStringSubmatch(sql)
		if m == nil {
			return "", false
		}
		return "app." + strings.ToLower(m[1]), true
	}
	return "", true
}
