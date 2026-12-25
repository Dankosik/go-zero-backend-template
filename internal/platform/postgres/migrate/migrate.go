package migrate

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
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

type Options struct {
	Owner           string
	Roles           []string
	Migrations      fs.FS
	ExtraMigrations []fs.FS
	VerifySQL       string
	ExtraVerifySQL  []string
	Config          postgres.Config
	River           RiverHook
}

type Plan struct {
	Roles []string `json:"roles"`
	River bool     `json:"river,omitzero"`
	Files []string `json:"files,omitzero"`
}

type RiverHook interface {
	Apply(context.Context, *pgxpool.Pool) error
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
		if err := o.River.Apply(ctx, pool); err != nil {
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
