//go:build integration

package pgtest

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/probe"
)

func DiagnosticReader(t *testing.T, admin *pgx.Conn, files ...string) *pgx.Conn {
	t.Helper()
	ctx := t.Context()
	cfg := admin.Config().Copy()
	cfg.User = cfg.Database + "_diag_ro"
	cfg.Password = string(probe.Password())
	owner := pgx.Identifier{cfg.Database + "_migrator"}.Sanitize()
	reader := pgx.Identifier{cfg.User}.Sanitize()
	db := pgx.Identifier{cfg.Database}.Sanitize()
	root := filepath.Dir(run(t, "", "go", "env", "GOMOD"))
	check(t, pgx.BeginFunc(ctx, admin, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "CREATE ROLE "+reader+" LOGIN PASSWORD '"+cfg.Password+"'; GRANT CONNECT ON DATABASE "+db+" TO "+reader+
			"; CREATE SCHEMA diagnostics; GRANT USAGE ON SCHEMA diagnostics TO "+reader+
			"; GRANT USAGE, CREATE ON SCHEMA diagnostics TO "+owner+
			"; SET LOCAL ROLE "+owner+"; SET LOCAL search_path = pg_catalog"); err != nil {
			return err
		}
		for _, name := range files {
			ddl, err := os.ReadFile(filepath.Join(root, "docs", "operations", "sql", name))
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(ddl)); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, "GRANT SELECT ON ALL TABLES IN SCHEMA diagnostics TO "+reader+
			"; RESET ROLE; REVOKE USAGE, CREATE ON SCHEMA diagnostics FROM "+owner)
		return err
	}))
	conn, err := pgx.ConnectConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}
