package migrate

import (
	"context"
	"database/sql"
	"errors"
)

const journalTable = "migrations.goose_db_version"

type checksumRow struct {
	filename string
	sha256   string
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
	recorded, err := readAppliedChecksums(ctx, tx)
	if err != nil {
		return failure(ctx, ErrHistory)
	}
	var applied map[int64]bool
	if hasGoose {
		applied, err = readGooseVersions(ctx, tx)
		if err != nil {
			return failure(ctx, ErrHistory)
		}
	}
	toInsert, err := planChecksumBackfill(sources, recorded, applied, hasGoose)
	if err != nil {
		return failure(ctx, err)
	}
	for _, src := range toInsert {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
			src.Version, src.Name, src.SHA256); err != nil {
			return failure(ctx, ErrHistory)
		}
	}
	if tx.Commit() != nil {
		return failure(ctx, ErrHistory)
	}
	return nil
}

func planChecksumBackfill(sources []source, recorded map[int64]checksumRow, applied map[int64]bool, hasGoose bool) ([]source, error) {
	byVersion := make(map[int64]source, len(sources))
	for _, s := range sources {
		byVersion[s.Version] = s
	}
	for version, row := range recorded {
		src, ok := byVersion[version]
		if !ok || src.Name != row.filename || src.SHA256 != row.sha256 {
			return nil, ErrHistory
		}
	}
	if !hasGoose {
		if len(recorded) > 0 {
			return nil, ErrHistory
		}
		return nil, nil
	}
	var maxApplied int64
	for version := range applied {
		if _, ok := byVersion[version]; !ok {
			return nil, ErrHistory
		}
		if version > maxApplied {
			maxApplied = version
		}
	}
	for version := range recorded {
		if !applied[version] {
			return nil, ErrHistory
		}
	}
	var backfill []source
	for _, src := range sources {
		if src.Version < maxApplied && !applied[src.Version] {
			return nil, ErrHistory
		}
		if !applied[src.Version] {
			continue
		}
		if _, ok := recorded[src.Version]; ok {
			continue
		}
		backfill = append(backfill, src)
	}
	return backfill, nil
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

func readGooseVersions(ctx context.Context, tx *sql.Tx) (map[int64]bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version_id, is_applied FROM migrations.goose_db_version ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	applied := make(map[int64]bool)
	for rows.Next() {
		var version int64
		var isApplied bool
		if err := rows.Scan(&version, &isApplied); err != nil || !isApplied || version < 0 {
			return nil, ErrHistory
		}
		if version == 0 {
			continue
		}
		if applied[version] {
			return nil, ErrHistory
		}
		applied[version] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return applied, nil
}

func recordChecksum(ctx context.Context, db *sql.DB, src source) error {
	if _, err := db.ExecContext(ctx,
		`INSERT INTO migrations.applied_checksums (version, filename, sha256) VALUES ($1, $2, $3)`,
		src.Version, src.Name, src.SHA256); err != nil {
		return failure(ctx, ErrHistory)
	}
	return nil
}
