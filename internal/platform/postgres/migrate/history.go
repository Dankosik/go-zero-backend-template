package migrate

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path"
	"time"

	"github.com/pressly/goose/v3/lock"
)

const journalTable = "migrations.goose_db_version"

type source struct {
	Version int64
	Name    string
	SHA256  string
	Data    []byte
}

type checksumRow struct {
	filename string
	sha256   string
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

func reconcileChecksums(ctx context.Context, db *sql.DB, sources []source, hasRiver bool) (err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return failure(ctx, errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	var hasChecksums, hasGoose, hasRiverTable bool
	if err := tx.QueryRowContext(ctx, `SELECT
		to_regclass('migrations.applied_checksums') IS NOT NULL,
		to_regclass('migrations.goose_db_version') IS NOT NULL,
		to_regclass('app.river_migration') IS NOT NULL`).Scan(&hasChecksums, &hasGoose, &hasRiverTable); err != nil {
		return failure(ctx, ErrHistory)
	}
	if !hasRiver && hasRiverTable {
		return failure(ctx, ErrHistory)
	}
	if !hasChecksums {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE migrations.applied_checksums (
			version bigint PRIMARY KEY CHECK (version > 0),
			filename text NOT NULL UNIQUE,
			sha256 text NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT now()
		);
		REVOKE ALL ON migrations.applied_checksums FROM PUBLIC`); err != nil {
			return failure(ctx, ErrHistory)
		}
	}
	byVersion := make(map[int64]source, len(sources))
	for _, s := range sources {
		byVersion[s.Version] = s
	}
	recorded, err := readAppliedChecksums(ctx, tx)
	if err != nil {
		return failure(ctx, ErrHistory)
	}
	for version, row := range recorded {
		src, ok := byVersion[version]
		if !ok || src.Name != row.filename || src.SHA256 != row.sha256 {
			return failure(ctx, ErrHistory)
		}
	}
	if !hasGoose {
		if len(recorded) > 0 {
			return failure(ctx, ErrHistory)
		}
		if tx.Commit() != nil {
			return failure(ctx, ErrHistory)
		}
		return nil
	}
	if err := syncGooseHistory(ctx, tx, sources, byVersion, recorded); err != nil {
		return failure(ctx, err)
	}
	if tx.Commit() != nil {
		return failure(ctx, ErrHistory)
	}
	return nil
}

func syncGooseHistory(ctx context.Context, tx *sql.Tx, sources []source, byVersion map[int64]source, recorded map[int64]checksumRow) error {
	appliedVersions, maxApplied, err := readGooseVersions(ctx, tx, byVersion)
	if err != nil {
		return ErrHistory
	}
	for version := range recorded {
		if !appliedVersions[version] {
			return ErrHistory
		}
	}
	for _, src := range sources {
		if src.Version < maxApplied && !appliedVersions[src.Version] {
			return ErrHistory
		}
		if !appliedVersions[src.Version] {
			continue
		}
		if _, ok := recorded[src.Version]; ok {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
			src.Version, src.Name, src.SHA256); err != nil {
			return ErrHistory
		}
	}
	return nil
}

func readAppliedChecksums(ctx context.Context, tx *sql.Tx) (map[int64]checksumRow, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version, filename, sha256 FROM migrations.applied_checksums ORDER BY version`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	recorded := make(map[int64]checksumRow)
	for rows.Next() {
		var version int64
		var row checksumRow
		if err := rows.Scan(&version, &row.filename, &row.sha256); err != nil {
			return nil, err
		}
		recorded[version] = row
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return recorded, rows.Close()
}

func readGooseVersions(ctx context.Context, tx *sql.Tx, byVersion map[int64]source) (map[int64]bool, int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version_id, is_applied FROM migrations.goose_db_version ORDER BY id`)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	applied := make(map[int64]bool)
	var maxApplied int64
	for rows.Next() {
		var version int64
		var isApplied bool
		if err := rows.Scan(&version, &isApplied); err != nil || !isApplied || version < 0 {
			return nil, 0, ErrHistory
		}
		if version == 0 {
			continue
		}
		if _, ok := byVersion[version]; !ok || applied[version] {
			return nil, 0, ErrHistory
		}
		applied[version] = true
		if version > maxApplied {
			maxApplied = version
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if err := rows.Close(); err != nil {
		return nil, 0, err
	}
	return applied, maxApplied, nil
}

func recordChecksum(ctx context.Context, db *sql.DB, src source) error {
	if _, err := db.ExecContext(ctx,
		`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
		src.Version, src.Name, src.SHA256); err != nil {
		return failure(ctx, ErrHistory)
	}
	return nil
}

func checkValidIndexes(ctx context.Context, db *sql.DB) error {
	var valid bool
	err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'app' AND NOT i.indisvalid
	)`).Scan(&valid)
	if err != nil || !valid {
		return failure(ctx, ErrPostconditions)
	}
	return nil
}

func verifyPostconditions(ctx context.Context, db *sql.DB, queries []string) (err error) {
	if err := checkValidIndexes(ctx, db); err != nil {
		return err
	}
	if len(queries) == 0 {
		return ctx.Err()
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return failure(ctx, errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	for _, query := range queries {
		if !passesCheck(ctx, tx, query) {
			return failure(ctx, ErrPostconditions)
		}
	}
	return ctx.Err()
}

func passesCheck(ctx context.Context, tx *sql.Tx, query string) bool {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return false
	}
	defer func() { _ = rows.Close() }()
	count, ok := 0, true
	for rows.Next() {
		var value any
		if rows.Scan(&value) != nil || value != true {
			ok = false
		}
		count++
	}
	extra := rows.NextResultSet()
	return rows.Close() == nil && rows.Err() == nil && !extra && ok && count == 1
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
