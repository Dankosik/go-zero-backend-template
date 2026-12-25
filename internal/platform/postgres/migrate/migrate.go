package migrate

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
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
	fileName          = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)
)

// Options configures a PostgreSQL schema migration run or CLI entrypoint.
//
// Roles must be one of the exact ordered slices ["app"], ["worker"], or ["app", "worker"].
// When River is non-nil, Roles must include "worker" and the merged migration sources must
// contain a *_river.sql file. VerifySQL and ExtraVerifySQL must each be a single SQL query
// returning exactly one row with boolean true.
type Options struct {
	Owner           string
	Roles           []string
	Migrations      fs.FS
	ExtraMigrations []fs.FS
	VerifySQL       string
	ExtraVerifySQL  []string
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
	provider, err := goose.NewProvider(goose.DialectPostgres, db, newSourceFS(sources),
		goose.WithDisableGlobalRegistry(true),
		goose.WithTableName(journalTable))
	if err != nil {
		return 0, ErrSources
	}
	byVersion := make(map[int64]source, len(sources))
	for _, s := range sources {
		byVersion[s.Version] = s
	}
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
	if err := verifyPostconditions(ctx, db, verifyQueries); err != nil {
		return applied, err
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
	return ErrSources
}

func (o Options) verifyQueries() []string {
	var queries []string
	if q := strings.TrimSpace(o.VerifySQL); q != "" {
		queries = append(queries, q)
	}
	for _, extra := range o.ExtraVerifySQL {
		if q := strings.TrimSpace(extra); q != "" {
			queries = append(queries, q)
		}
	}
	return queries
}

func (o Options) collectSources() ([]source, error) {
	all, err := readSourcesFS(o.Migrations)
	if err != nil {
		return nil, err
	}
	for _, extra := range o.ExtraMigrations {
		more, err := readSourcesFS(extra)
		if err != nil {
			return nil, err
		}
		all = append(all, more...)
	}
	slices.SortFunc(all, func(a, b source) int { return cmp.Compare(a.Version, b.Version) })
	for i := 1; i < len(all); i++ {
		if all[i-1].Version == all[i].Version {
			return nil, ErrSources
		}
	}
	if o.River != nil && !slices.ContainsFunc(all, func(s source) bool {
		return strings.HasSuffix(s.Name, "_river.sql")
	}) {
		return nil, ErrSources
	}
	return all, nil
}

func readSourcesFS(fsys fs.FS) ([]source, error) {
	if fsys == nil {
		return nil, ErrSources
	}
	dirFS, err := unwrapMigrationsDir(fsys)
	if err != nil {
		return nil, ErrSources
	}
	entries, err := fs.ReadDir(dirFS, ".")
	if err != nil || len(entries) == 0 {
		return nil, ErrSources
	}
	sources := make([]source, 0, len(entries))
	var previous int64
	for _, entry := range entries {
		name := entry.Name()
		match := fileName.FindStringSubmatch(name)
		if entry.IsDir() || match == nil {
			return nil, ErrSources
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version <= previous {
			return nil, ErrSources
		}
		data, err := fs.ReadFile(dirFS, name)
		if err != nil || len(data) == 0 {
			return nil, ErrSources
		}
		sources = append(sources, source{
			Version: version,
			Name:    name,
			SHA256:  fmt.Sprintf("sha256:%x", sha256.Sum256(data)),
			Data:    data,
		})
		previous = version
	}
	return sources, nil
}

func unwrapMigrationsDir(fsys fs.FS) (fs.FS, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	if len(entries) == 1 && entries[0].IsDir() && entries[0].Name() == "migrations" {
		return fs.Sub(fsys, "migrations")
	}
	return fsys, nil
}

type source struct {
	Version int64
	Name    string
	SHA256  string
	Data    []byte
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

type sourceFS []source

func newSourceFS(sources []source) sourceFS { return sourceFS(sources) }

func (f sourceFS) Glob(pattern string) ([]string, error) {
	var matches []string
	for _, s := range f {
		ok, err := path.Match(pattern, s.Name)
		if err != nil {
			return nil, err
		}
		if ok {
			matches = append(matches, s.Name)
		}
	}
	return matches, nil
}

func (f sourceFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	for _, s := range f {
		if s.Name == name {
			return &sourceFile{Reader: bytes.NewReader(s.Data), name: s.Name}, nil
		}
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

type sourceFile struct {
	*bytes.Reader
	name string
}

func (f *sourceFile) Stat() (fs.FileInfo, error) { return f, nil }
func (*sourceFile) Close() error                 { return nil }
func (f *sourceFile) Name() string               { return f.name }
func (*sourceFile) Mode() fs.FileMode            { return 0o444 }
func (*sourceFile) ModTime() time.Time           { return time.Time{} }
func (*sourceFile) IsDir() bool                  { return false }
func (*sourceFile) Sys() any                     { return nil }
