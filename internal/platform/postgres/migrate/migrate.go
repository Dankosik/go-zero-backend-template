package migrate

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"slices"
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
	ErrSources        = errors.New("migration_sources")
	ErrHistory        = errors.New("migration_history")
	ErrPostconditions = errors.New("migration_postconditions")
	errSession        = errors.New("migration_session")
)

// Options configures a PostgreSQL schema migration run or CLI entrypoint.
//
// Base and every entry in Extra require a migration filesystem. The SQL files
// run in version order and must have unique, positive five-digit versions
// across all filesystems. After migration, verification queries run in Base,
// Extra, then SchemaVerifySQL order.
// Each non-empty check must be a single query returning exactly one row with boolean true.
// Diagnostic check numbers count non-empty queries starting at 1.
//
// Roles declares the runtime roles for configuration validation and the plan.
// It must be one of the exact ordered slices ["app"], ["worker"], or ["app", "worker"].
// When River is non-nil, Roles must include "worker" and the merged sources
// must contain a *_river.sql file. The hook creates River objects before the
// service SQL runs, so that SQL can grant access to them.
//
// For new platform tables, copy the brick's schema.sql and any selected grants
// once into the service's numbered files. For example, copy jobs/migrate/schema.sql
// as 00002_river.sql and optionally enqueue_app.sql as 00003_enqueue_app.sql.
// Include matching privilege checks in SchemaVerifySQL even for existing tables.
type Options struct {
	Owner           string
	Roles           []string
	Base            Input
	Extra           []Input
	SchemaVerifySQL []string
	Config          postgres.Config
	River           func(context.Context, *pgxpool.Pool) error
}

type Plan struct {
	Roles []string `json:"roles"`
	River bool     `json:"river,omitzero"`
	Files []string `json:"files,omitzero"`
}

func (o Options) Plan() (Plan, error) {
	if err := validRoles(o.Roles, o.River != nil); err != nil {
		return Plan{}, err
	}
	sources, err := o.collectSources()
	if err != nil {
		return Plan{}, err
	}
	names := make([]string, len(sources))
	for i, s := range sources {
		names[i] = s.Name
	}
	return Plan{
		Roles: slices.Clone(o.Roles),
		River: o.River != nil,
		Files: names,
	}, nil
}

// Main runs the migrator CLI entrypoint.
// With "--plan", it prints the JSON migration Plan to stdout without connecting.
// With no arguments, it overwrites Config from DATA_ADDRESS, DATA_PASSWORD_FILE,
// DATA_CA_FILE, Owner, and Owner+"_migrator", then runs Run under a 35s watchdog.
func (o Options) Main() {
	opts := o
	if len(os.Args) == 2 && os.Args[1] == "--plan" {
		p, err := opts.Plan()
		if err != nil || json.MarshalWrite(os.Stdout, p) != nil {
			fmt.Fprintln(os.Stderr, "migration_sources")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "migration_usage")
		os.Exit(2)
	}
	opts.Config = postgres.Config{
		Address:      os.Getenv("DATA_ADDRESS"),
		Database:     opts.Owner,
		User:         opts.Owner + "_migrator",
		PasswordFile: os.Getenv("DATA_PASSWORD_FILE"),
		CAFile:       os.Getenv("DATA_CA_FILE"),
	}
	watchdog := time.AfterFunc(35*time.Second, func() {
		fmt.Fprintln(os.Stderr, "migration_timeout")
		os.Exit(1)
	})
	applied, err := Run(context.Background(), opts)
	watchdog.Stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, errorCode(err))
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied) //nolint:forbidigo // CLI command result on stdout
}

func errorCode(err error) string {
	switch {
	case errors.Is(err, errSession):
		return "migration_session"
	case errors.Is(err, postgres.ErrConfig):
		return "postgres_config"
	case errors.Is(err, postgres.ErrTarget):
		return "postgres_target"
	case errors.Is(err, ErrSources):
		return "migration_sources"
	case errors.Is(err, ErrHistory):
		return "migration_history"
	case errors.Is(err, ErrPostconditions):
		return "migration_postconditions"
	case errors.Is(err, context.DeadlineExceeded):
		return "migration_timeout"
	default:
		return "migration_failed"
	}
}

// Run applies migrations and verifies schema postconditions. Applied counts
// new Goose migrations whose checksums were successfully recorded. River
// migrations and checksum backfill are excluded from the count. An error can
// follow durable changes, including a Goose migration whose checksum is missing.
func Run(ctx context.Context, o Options) (applied int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := validRoles(o.Roles, o.River != nil); err != nil {
		return 0, err
	}
	sources, err := o.collectSources()
	if err != nil {
		return 0, err
	}
	verifyQueries := o.verifyQueries()
	o.Config.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, o.Owner, o.Config)
	if err != nil {
		return 0, err
	}
	defer pool.Close()
	// OpenDBFromPool keeps zero idle connections in database/sql, so closing the
	// sql.Conn after locking returns the sole physical session to pgxpool for River
	// and Goose. The session keeps its lock, and NewMigrationPool forbids replacement.
	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()

	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, errSession
	}
	if err := lockSession(ctx, db, locker); err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, unlockSession(ctx, db, locker)) }()

	if err := reconcileChecksums(ctx, db, sources, o.River != nil); err != nil {
		return 0, err
	}
	if err := checkValidIndexes(ctx, db); err != nil {
		return 0, err
	}
	if o.River != nil {
		if err := o.River(ctx, pool); err != nil {
			return 0, err
		}
	}
	applied, err = applyGoose(ctx, db, sources)
	if err != nil {
		return applied, err
	}
	if err := verifyPostconditions(ctx, db, verifyQueries); err != nil {
		return applied, err
	}
	return applied, nil
}

func applyGoose(ctx context.Context, db *sql.DB, sources []source) (int, error) {
	files := make(fstest.MapFS, len(sources))
	byVersion := make(map[int64]source, len(sources))
	for _, s := range sources {
		files[s.Name] = &fstest.MapFile{Data: s.Data, Mode: 0o444}
		byVersion[s.Version] = s
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithDisableGlobalRegistry(true),
		goose.WithTableName(journalTable))
	if err != nil {
		return 0, ErrSources
	}
	applied := 0
	for {
		result, err := provider.UpByOne(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
			break
		}
		if err != nil {
			return applied, err
		}
		if result.Empty || result.Source == nil {
			return applied, ErrSources
		}
		src, ok := byVersion[result.Source.Version]
		if !ok {
			return applied, ErrHistory
		}
		if err := recordChecksum(ctx, db, src); err != nil {
			return applied, err
		}
		applied++
	}
	return applied, nil
}

func validRoles(roles []string, hasRiver bool) error {
	if slices.Equal(roles, []string{"worker"}) || slices.Equal(roles, []string{"app", "worker"}) {
		return nil
	}
	if !hasRiver && slices.Equal(roles, []string{"app"}) {
		return nil
	}
	if hasRiver {
		return fmt.Errorf("invalid Roles, River requires [worker] or [app worker]: %w", ErrSources)
	}
	return fmt.Errorf("invalid Roles, expected [app], [worker], or [app worker]: %w", ErrSources)
}

func (o Options) verifyQueries() []string {
	var queries []string
	appendQuery := func(query string) {
		if q := strings.TrimSpace(query); q != "" {
			queries = append(queries, q)
		}
	}
	appendQuery(o.Base.VerifySQL)
	for _, input := range o.Extra {
		appendQuery(input.VerifySQL)
	}
	for _, query := range o.SchemaVerifySQL {
		appendQuery(query)
	}
	return queries
}

func failure(ctx context.Context, kind error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return kind
}

func lockSession(ctx context.Context, db *sql.DB, locker lock.SessionLocker) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	lockErr := locker.SessionLock(ctx, conn)
	closeErr := conn.Close()
	if lockErr != nil {
		return failure(ctx, errSession)
	}
	if closeErr != nil {
		return failure(ctx, errSession)
	}
	return nil
}

func unlockSession(ctx context.Context, db *sql.DB, locker lock.SessionLocker) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	conn, err := db.Conn(cleanup)
	if err != nil {
		return errSession
	}
	unlockErr := locker.SessionUnlock(cleanup, conn)
	closeErr := conn.Close()
	if unlockErr != nil || closeErr != nil {
		return failure(cleanup, errSession)
	}
	return nil
}
