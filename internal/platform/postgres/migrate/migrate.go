package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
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
)

type Options struct {
	Owner      string
	Roles      []string
	Dir        string
	VerifyFile string
	Extension  string
	Config     postgres.Config
	River      RiverHook
	Release    *Release
}

type Release struct {
	Revision string
	Image    string
	Manifest string
}

type RiverHook interface {
	Plan() (*RiverRelease, error)
	Apply(context.Context, *pgxpool.Pool, *RiverRelease) error
	Verify(context.Context, *sql.Tx, Profile, bool) error
	VerifyPostconditions(context.Context, *sql.Tx, Profile) error
}

func (o Options) Main() {
	opts := o
	opts.Dir, opts.VerifyFile = "migrations", "verify.sql"
	if len(os.Args) == 2 && os.Args[1] == "--plan" {
		p, err := opts.Plan()
		if err != nil || json.MarshalWrite(os.Stdout, p) != nil {
			fmt.Fprintln(os.Stderr, "migration_bundle")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) >= 2 && os.Args[1] == "--check" {
		if err := checkInputs(os.Stdin, os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 5 && os.Args[1] == "--release" {
		opts.Release = &Release{Revision: os.Args[2], Image: os.Args[3], Manifest: os.Args[4]}
	} else if len(os.Args) != 1 {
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
		case errors.Is(err, ErrBundle):
			code = "migration_bundle"
		case errors.Is(err, ErrHistory):
			code = "migration_history"
		case errors.Is(err, ErrPostconditions):
			code = "migration_postconditions"
		case errors.Is(err, context.DeadlineExceeded):
			code = "migration_timeout"
		}
		fmt.Fprintln(os.Stderr, code)
		os.Exit(1)
	}
	fmt.Printf("applied=%d\n", applied) //nolint:forbidigo // CLI command result on stdout
}

func Run(ctx context.Context, o Options) (applied int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	o.Config.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, o.Owner, o.Config)
	if err != nil {
		return 0, err
	}
	defer pool.Close()
	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()
	o.Dir = filepath.Clean(o.Dir)
	files, sources, err := o.sources()
	if err != nil {
		return 0, err
	}
	profile, err := o.Plan()
	if err != nil {
		return 0, err
	}
	release, checkSQL, err := o.admit(profile, sources)
	if err != nil {
		return 0, err
	}
	if profile.River != nil && !slices.ContainsFunc(sources, func(file Source) bool {
		return strings.HasSuffix(file.Name, "_river.sql")
	}) {
		return 0, errSources
	}
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 10), lock.WithUnlockTimeout(1, 2))
	if err != nil {
		return 0, err
	}
	guard := &releaseLock{SessionLocker: locker, profile: profile, river: o.River, files: sources, release: release, indexes: make(map[int64]string)}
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
		if err := o.River.Apply(ctx, pool, profile.River); err != nil {
			return 0, err
		}
	}
	if _, err := provider.GetDBVersion(ctx); err != nil {
		return 0, err
	}
	for {
		result, err := provider.UpByOne(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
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

func (o Options) sources() (fstest.MapFS, []Source, error) {
	files, sources, err := migrationFiles(o.Dir)
	if err != nil || o.Extension == "" {
		return files, sources, err
	}
	extra, more, err := migrationFiles(filepath.Join(o.Extension, "migrations"))
	if err != nil {
		return nil, nil, err
	}
	sources = append(sources, more...)
	slices.SortFunc(sources, func(a, b Source) int { return cmp.Compare(a.Version, b.Version) })
	for i := 1; i < len(sources); i++ {
		if sources[i-1].Version == sources[i].Version {
			return nil, nil, errSources
		}
	}
	maps.Copy(files, extra)
	return files, sources, nil
}

func migrationFiles(dir string) (files fstest.MapFS, sources []Source, err error) {
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return nil, nil, errSources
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
	sources = make([]Source, len(entries))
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
		sources[i] = NewSource(version, name, data)
		previous = version
	}
	return files, sources, nil
}

func checkInputs(stdin io.Reader, paths []string) error {
	if len(paths) == 0 {
		data, err := io.ReadAll(stdin)
		if err != nil {
			return errSources
		}
		if _, ok := validateUp(data); !ok {
			return errSources
		}
		return nil
	}
	for _, path := range paths {
		data, err := os.ReadFile(path) //nolint:gosec // G304: caller-supplied migration file path
		if err != nil {
			return fmt.Errorf("%s: %w", path, errSources)
		}
		if _, ok := validateUp(data); !ok {
			return fmt.Errorf("%s: %w", path, errSources)
		}
	}
	return nil
}
