//go:build integration

package database_test

import (
	"bytes"
	"context"
	dbsql "database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"

	"example.com/backend/internal/platform/idempotency"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	eventMailRoot        = "../../../examples/invitations/events/mail"
	pendingConstraintDef = "CHECK (((status <> 'pending'::text) OR ((attempt_count = 0) AND (uncertain_since IS NULL))))"
)

type mailSchemaVariant struct {
	name       string
	owner      string
	roles      string
	roleList   []string
	dir        string
	verifyFile string
	extension  string
	inserter   string
	worker     string
}

func mailSchemaVariants() []mailSchemaVariant {
	return []mailSchemaVariant{
		{
			name:       "booking_jobs",
			owner:      "booking",
			roles:      "app,worker",
			roleList:   []string{"app", "worker"},
			dir:        "../../../examples/booking/migrations",
			verifyFile: "../../../examples/booking/verify.sql",
			extension:  "../../../examples/booking/jobs",
			inserter:   "booking_app",
			worker:     "booking_worker",
		},
		{
			name:       "invitations_jobs",
			owner:      "invitations",
			roles:      "app,worker",
			roleList:   []string{"app", "worker"},
			dir:        "../../../examples/invitations/migrations",
			verifyFile: "../../../examples/invitations/verify.sql",
			extension:  "../../../examples/invitations/jobs",
			inserter:   "invitations_app",
			worker:     "invitations_worker",
		},
		{
			name:       "invitations_event_mail",
			owner:      "mail",
			roles:      "worker",
			roleList:   []string{"worker"},
			dir:        eventMailRoot + "/migrations",
			verifyFile: eventMailRoot + "/verify.sql",
			inserter:   "mail_worker",
			worker:     "mail_worker",
		},
	}
}

func assertSQL(t *testing.T, ctx context.Context, c *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(ctx, query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", query)
	}
}

func platformSchema(t *testing.T, parts ...string) string {
	t.Helper()
	elems := append([]string{"..", "..", "..", "internal", "platform"}, parts...)
	return string(read(t, filepath.Join(elems...)))
}

func TestMailAndReceiptPostconditions(t *testing.T) {
	c := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	for _, variant := range mailSchemaVariants() {
		t.Run(variant.name, func(t *testing.T) {
			c.Prepare(t, variant.owner, variant.roles)
			opts := migrate.Options{
				Owner:      variant.owner,
				Roles:      variant.roleList,
				River:      jobsmigrate.River{},
				Dir:        variant.dir,
				VerifyFile: variant.verifyFile,
				Extension:  variant.extension,
				Config:     c.Config(variant.owner + "_migrator"),
			}
			applied, err := migrate.Run(ctx, opts)
			check(t, err)
			if applied == 0 {
				t.Fatalf("expected initial migrations for %s, got applied=0", variant.name)
			}
			reapplied, err := migrate.Run(ctx, opts)
			check(t, err)
			if reapplied != 0 {
				t.Fatalf("expected idempotent rerun for %s, got applied=%d", variant.name, reapplied)
			}

			admin := connect(t, c.AdminDSN(variant.owner))

			type mutation struct {
				name    string
				apply   []string
				restore []string
			}
			cases := []mutation{
				{
					name:    "worker_extra_insert_status",
					apply:   []string{"GRANT INSERT (status) ON app.mail_deliveries TO " + variant.worker},
					restore: []string{"REVOKE INSERT (status) ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name: "worker_table_insert_mail_deliveries",
					apply: []string{
						"GRANT INSERT ON app.mail_deliveries TO " + variant.worker,
					},
					restore: []string{
						"REVOKE INSERT ON app.mail_deliveries FROM " + variant.worker,
						"GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO " + variant.worker,
					},
				},
				{
					name:    "worker_missing_insert_send_by",
					apply:   []string{"REVOKE INSERT (send_by) ON app.mail_deliveries FROM " + variant.worker},
					restore: []string{"GRANT INSERT (send_by) ON app.mail_deliveries TO " + variant.worker},
				},
				{
					name:    "worker_missing_update_status",
					apply:   []string{"REVOKE UPDATE (status) ON app.mail_deliveries FROM " + variant.worker},
					restore: []string{"GRANT UPDATE (status) ON app.mail_deliveries TO " + variant.worker},
				},
				{
					name:    "worker_extra_update_delivery_key",
					apply:   []string{"GRANT UPDATE (delivery_key) ON app.mail_deliveries TO " + variant.worker},
					restore: []string{"REVOKE UPDATE (delivery_key) ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name:    "worker_extra_delete_mail_deliveries",
					apply:   []string{"GRANT DELETE ON app.mail_deliveries TO " + variant.worker},
					restore: []string{"REVOKE DELETE ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name:    "worker_extra_references_mail_deliveries",
					apply:   []string{"GRANT REFERENCES ON app.mail_deliveries TO " + variant.worker},
					restore: []string{"REVOKE REFERENCES ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name:    "worker_extra_trigger_maintain_mail_deliveries",
					apply:   []string{"GRANT TRIGGER, MAINTAIN ON app.mail_deliveries TO " + variant.worker},
					restore: []string{"REVOKE TRIGGER, MAINTAIN ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name: "worker_table_update_mail_deliveries",
					apply: []string{
						"GRANT UPDATE ON app.mail_deliveries TO " + variant.worker,
					},
					restore: []string{
						"REVOKE UPDATE ON app.mail_deliveries FROM " + variant.worker,
						"GRANT UPDATE (status, dedupe_scope, request_sha256, active_attempt_id, attempt_count, first_attempted_at, last_attempted_at, uncertain_since, provider_name, provider_message_id, provider_replayed, cancel_reason, last_error_code, river_job_id, accepted_at, finalized_at) ON app.mail_deliveries TO " + variant.worker,
					},
				},
				{
					name:    "worker_grant_option_update_status",
					apply:   []string{"GRANT UPDATE (status) ON app.mail_deliveries TO " + variant.worker + " WITH GRANT OPTION"},
					restore: []string{"REVOKE GRANT OPTION FOR UPDATE (status) ON app.mail_deliveries FROM " + variant.worker},
				},
				{
					name:    "public_select_mail_deliveries",
					apply:   []string{"GRANT SELECT ON app.mail_deliveries TO PUBLIC"},
					restore: []string{"REVOKE SELECT ON app.mail_deliveries FROM PUBLIC"},
				},
				{
					name:    "public_insert_delivery_id",
					apply:   []string{"GRANT INSERT (delivery_id) ON app.mail_deliveries TO PUBLIC"},
					restore: []string{"REVOKE INSERT (delivery_id) ON app.mail_deliveries FROM PUBLIC"},
				},
				{
					name:    "worker_extra_update_recovery",
					apply:   []string{"GRANT UPDATE (reason) ON app.mail_delivery_recovery TO " + variant.worker},
					restore: []string{"REVOKE UPDATE (reason) ON app.mail_delivery_recovery FROM " + variant.worker},
				},
				{
					name:    "worker_missing_insert_recovery",
					apply:   []string{"REVOKE INSERT ON app.mail_delivery_recovery FROM " + variant.worker},
					restore: []string{"GRANT INSERT ON app.mail_delivery_recovery TO " + variant.worker},
				},
				{
					name:    "public_select_recovery",
					apply:   []string{"GRANT SELECT ON app.mail_delivery_recovery TO PUBLIC"},
					restore: []string{"REVOKE SELECT ON app.mail_delivery_recovery FROM PUBLIC"},
				},
				{
					name:    "rename_open_index",
					apply:   []string{"ALTER INDEX app.mail_deliveries_open_idx RENAME TO mail_deliveries_open_gone"},
					restore: []string{"ALTER INDEX app.mail_deliveries_open_gone RENAME TO mail_deliveries_open_idx"},
				},
				{
					name:    "rename_source_index",
					apply:   []string{"ALTER INDEX app.mail_deliveries_source_idx RENAME TO mail_deliveries_source_gone"},
					restore: []string{"ALTER INDEX app.mail_deliveries_source_gone RENAME TO mail_deliveries_source_idx"},
				},
				{
					name:    "rename_recovery_delivery_index",
					apply:   []string{"ALTER INDEX app.mail_delivery_recovery_delivery_idx RENAME TO mail_delivery_recovery_delivery_gone"},
					restore: []string{"ALTER INDEX app.mail_delivery_recovery_delivery_gone RENAME TO mail_delivery_recovery_delivery_idx"},
				},
				{
					name: "non_unique_closed_once_index",
					apply: []string{
						"DROP INDEX app.mail_delivery_recovery_closed_once",
						"SET ROLE " + variant.owner + "_migrator; CREATE INDEX mail_delivery_recovery_closed_once ON app.mail_delivery_recovery (delivery_id) WHERE action IN ('dispose', 'reissue'); RESET ROLE",
					},
					restore: []string{
						"DROP INDEX app.mail_delivery_recovery_closed_once",
						"SET ROLE " + variant.owner + "_migrator; CREATE UNIQUE INDEX mail_delivery_recovery_closed_once ON app.mail_delivery_recovery (delivery_id) WHERE action IN ('dispose', 'reissue'); RESET ROLE",
					},
				},
				{
					name:    "drop_delivery_key_unique",
					apply:   []string{"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_deliveries_delivery_key_key"},
					restore: []string{"ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_deliveries_delivery_key_key UNIQUE (delivery_key)"},
				},
				{
					name:    "exclude_second_delivery_for_source",
					apply:   []string{"ALTER TABLE app.mail_deliveries ADD CONSTRAINT one_per_source EXCLUDE USING btree (source_id WITH =)"},
					restore: []string{"ALTER TABLE app.mail_deliveries DROP CONSTRAINT one_per_source"},
				},
				{
					name:    "exclude_second_recovery_for_delivery",
					apply:   []string{"ALTER TABLE app.mail_delivery_recovery ADD CONSTRAINT one_per_delivery EXCLUDE USING btree (delivery_id WITH =)"},
					restore: []string{"ALTER TABLE app.mail_delivery_recovery DROP CONSTRAINT one_per_delivery"},
				},
				{
					name:    "drop_attempt_count_default",
					apply:   []string{"ALTER TABLE app.mail_deliveries ALTER COLUMN attempt_count DROP DEFAULT"},
					restore: []string{"ALTER TABLE app.mail_deliveries ALTER COLUMN attempt_count SET DEFAULT 0"},
				},
				{
					name:    "truncate_uncertain_since_typmod",
					apply:   []string{"ALTER TABLE app.mail_deliveries ALTER COLUMN uncertain_since TYPE timestamptz(0)"},
					restore: []string{"ALTER TABLE app.mail_deliveries ALTER COLUMN uncertain_since TYPE timestamptz"},
				},
				{
					name:    "drop_recovery_replacement_fk",
					apply:   []string{"ALTER TABLE app.mail_delivery_recovery DROP CONSTRAINT mail_delivery_recovery_replacement_delivery_id_fkey"},
					restore: []string{"ALTER TABLE app.mail_delivery_recovery ADD CONSTRAINT mail_delivery_recovery_replacement_delivery_id_fkey FOREIGN KEY (replacement_delivery_id) REFERENCES app.mail_deliveries (delivery_id)"},
				},
				{
					name:    "drop_recovery_action_check",
					apply:   []string{"ALTER TABLE app.mail_delivery_recovery DROP CONSTRAINT mail_delivery_recovery_action_check"},
					restore: []string{"ALTER TABLE app.mail_delivery_recovery ADD CONSTRAINT mail_delivery_recovery_action_check CHECK (action IN ('retry', 'retry_idempotent', 'confirm_accepted', 'dispose', 'reissue'))"},
				},
			}
			if variant.inserter != variant.worker {
				cases = append(cases,
					mutation{
						name:    "app_missing_insert_send_by",
						apply:   []string{"REVOKE INSERT (send_by) ON app.mail_deliveries FROM " + variant.inserter},
						restore: []string{"GRANT INSERT (send_by) ON app.mail_deliveries TO " + variant.inserter},
					},
					mutation{
						name:    "app_extra_insert_status",
						apply:   []string{"GRANT INSERT (status) ON app.mail_deliveries TO " + variant.inserter},
						restore: []string{"REVOKE INSERT (status) ON app.mail_deliveries FROM " + variant.inserter},
					},
					mutation{
						name:    "app_extra_select_mail_deliveries",
						apply:   []string{"GRANT SELECT ON app.mail_deliveries TO " + variant.inserter},
						restore: []string{"REVOKE SELECT ON app.mail_deliveries FROM " + variant.inserter},
					},
					mutation{
						name:    "app_extra_select_recovery",
						apply:   []string{"GRANT SELECT ON app.mail_delivery_recovery TO " + variant.inserter},
						restore: []string{"REVOKE SELECT ON app.mail_delivery_recovery FROM " + variant.inserter},
					},
				)
			}

			if variant.owner == "invitations" {
				cases = append(cases,
					mutation{
						name:    "receipt_worker_select",
						apply:   []string{"GRANT SELECT ON app.request_receipt TO invitations_worker"},
						restore: []string{"REVOKE SELECT ON app.request_receipt FROM invitations_worker"},
					},
					mutation{
						name:    "receipt_app_update",
						apply:   []string{"GRANT UPDATE (response) ON app.request_receipt TO invitations_app"},
						restore: []string{"REVOKE UPDATE (response) ON app.request_receipt FROM invitations_app"},
					},
					mutation{
						name:    "receipt_public_select",
						apply:   []string{"GRANT SELECT ON app.request_receipt TO PUBLIC"},
						restore: []string{"REVOKE SELECT ON app.request_receipt FROM PUBLIC"},
					},
					mutation{
						name:    "receipt_app_missing_insert",
						apply:   []string{"REVOKE INSERT ON app.request_receipt FROM invitations_app"},
						restore: []string{"GRANT INSERT ON app.request_receipt TO invitations_app"},
					},
				)
			}

			cases = append(cases,
				mutation{
					name: "not_valid_not_null_send_by",
					apply: []string{
						"ALTER TABLE app.mail_deliveries ALTER COLUMN send_by DROP NOT NULL",
						"ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_send_by_nn NOT NULL send_by NOT VALID",
					},
					restore: []string{
						"ALTER TABLE app.mail_deliveries VALIDATE CONSTRAINT mail_send_by_nn",
					},
				},
				mutation{
					name: "extra_unique_index_mail_deliveries",
					apply: []string{
						"SET ROLE " + variant.owner + "_migrator; CREATE UNIQUE INDEX mail_deliveries_extra_uidx ON app.mail_deliveries (source_kind, source_id); RESET ROLE",
					},
					restore: []string{
						"DROP INDEX app.mail_deliveries_extra_uidx",
					},
				},
			)

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					for _, stmt := range tc.apply {
						sql(t, admin, stmt)
					}
					_, err := migrate.Run(ctx, opts)
					if !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("mutation %s: got err=%v, want ErrPostconditions", tc.name, err)
					}
					for _, stmt := range tc.restore {
						sql(t, admin, stmt)
					}
					reapplied, err := migrate.Run(ctx, opts)
					check(t, err)
					if reapplied != 0 {
						t.Fatalf("restore %s: got applied=%d, want 0", tc.name, reapplied)
					}
				})
			}

			t.Run("drop_pending_invariant_constraint", func(t *testing.T) {
				var conName string
				check(t, admin.QueryRow(ctx, `SELECT conname FROM pg_catalog.pg_constraint
					WHERE conrelid = 'app.mail_deliveries'::regclass
						AND contype = 'c'
						AND pg_get_constraintdef(oid) = $1`, pendingConstraintDef).Scan(&conName))
				sql(t, admin, `ALTER TABLE app.mail_deliveries DROP CONSTRAINT "`+conName+`"`)
				_, err := migrate.Run(ctx, opts)
				if !errors.Is(err, migrate.ErrPostconditions) {
					t.Fatalf("dropping pending invariant in %s: got err=%v, want ErrPostconditions", variant.name, err)
				}
				sql(t, admin, `ALTER TABLE app.mail_deliveries ADD CONSTRAINT "`+conName+`" CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL))`)
				reapplied, err := migrate.Run(ctx, opts)
				check(t, err)
				if reapplied != 0 {
					t.Fatalf("restore pending invariant in %s: got applied=%d, want 0", variant.name, reapplied)
				}
			})

			t.Run("two_notices_for_one_source", func(t *testing.T) {
				writer := connect(t, c.DSN(variant.inserter))
				if variant.inserter != variant.worker {
					deny(t, writer, "SELECT delivery_key FROM app.mail_deliveries")
				}
				inserter, err := jobenqueue.NewInserter()
				check(t, err)
				source := uuid.NewString()
				sendBy := time.Now().UTC().Add(time.Hour)
				for _, notice := range []struct {
					kind    string
					created bool
				}{{"confirmation", true}, {"confirmation", false}, {"cancellation", true}} {
					check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error {
						_, created, err := mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
							DeliveryKey:     notice.kind + ":" + source,
							SourceKind:      notice.kind,
							SourceID:        source,
							TemplateName:    notice.kind,
							TemplateVersion: 1,
							SendBy:          sendBy,
						})
						if err != nil {
							return err
						}
						if created != notice.created {
							return fmt.Errorf("%s created=%t, want %t", notice.kind, created, notice.created)
						}
						return nil
					}))
				}
				assertSQL(t, ctx, admin, `SELECT count(*) = 2 AND count(j.id) = 2
					AND count(DISTINCT d.delivery_id) = 2
					FROM app.mail_deliveries d
					LEFT JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
						AND j.queue = 'mail' AND j.kind = 'mail_send_v1'
					WHERE d.source_id = $1`, source)
			})
		})
	}
}

func TestPortablePlatformSchemasVerbatim(t *testing.T) {
	c := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	t.Run("app_and_worker_custom_owner", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_clinic.sql"), `-- +goose Up
CREATE TABLE app.bookings (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    patient_email text NOT NULL CHECK (patient_email <> '')
);
GRANT SELECT (id), INSERT (id, patient_email) ON app.bookings TO clinic_app;
`)
		write(t, filepath.Join(migDir, "00002_request_receipt.sql"), platformSchema(t, "idempotency", "schema.sql"))
		write(t, filepath.Join(migDir, "00003_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00004_mail_deliveries.sql"), platformSchema(t, "mail", "enqueue", "schema.sql"))
		write(t, filepath.Join(migDir, "00005_mail_recovery.sql"), platformSchema(t, "mail", "recover", "schema.sql"))
		write(t, filepath.Join(migDir, "00006_mail_source.sql"), `-- +goose Up
CREATE VIEW app.clinic_mail_source AS
SELECT id, patient_email FROM app.bookings FOR SHARE;
GRANT SELECT ON app.clinic_mail_source TO clinic_worker;
`)
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, `SELECT to_regclass('app.request_receipt') IS NOT NULL
AND to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND has_table_privilege('clinic_worker', 'app.clinic_mail_source', 'SELECT')
AND NOT has_any_column_privilege('clinic_worker', 'app.bookings', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('clinic_worker', 'app.bookings', 'DELETE,TRUNCATE');
`)

		c.Prepare(t, "clinic", "app,worker")
		opts := migrate.Options{
			Owner:      "clinic",
			Roles:      []string{"app", "worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("clinic_migrator"),
		}
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 6 {
			t.Fatalf("applied=%d, want 6", applied)
		}
		reapplied, err := migrate.Run(ctx, opts)
		check(t, err)
		if reapplied != 0 {
			t.Fatalf("reapplied=%d, want 0", reapplied)
		}

		appPool := openPool(t, c, "clinic_app")
		inserter, err := jobenqueue.NewInserter()
		check(t, err)
		bookingID := uuid.Must(uuid.NewV7())
		scope := idempotency.Scope{
			TenantID:    uuid.Must(uuid.NewV7()).String(),
			PrincipalID: uuid.Must(uuid.NewV7()).String(),
			Operation:   "clinic.book",
			Key:         uuid.Must(uuid.NewV7()).String(),
		}
		var deliveryID string
		check(t, pgx.BeginFunc(ctx, appPool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.bookings (id, patient_email) VALUES ($1, $2)`, bookingID, "patient@example.test"); err != nil {
				return err
			}
			if _, inserted, err := idempotency.SaveTx(ctx, tx, scope, idempotency.Receipt{
				ComparisonVersion: 1,
				Intent:            []byte(`{"slot":"s1"}`),
				ResponseVersion:   1,
				HTTPStatus:        201,
				Response:          []byte(`{"id":"` + bookingID.String() + `"}`),
			}); err != nil || !inserted {
				return errors.New("save receipt failed")
			}
			var created bool
			deliveryID, created, err = mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
				DeliveryKey:     "booking:" + bookingID.String(),
				SourceKind:      "booking",
				SourceID:        bookingID.String(),
				TemplateName:    "booking_confirmed",
				TemplateVersion: 1,
				SendBy:          time.Now().UTC().Add(time.Hour),
			})
			if err != nil || !created {
				return errors.New("record mail failed")
			}
			return nil
		}))

		workerConn := connect(t, c.DSN("clinic_worker"))
		deny(t, workerConn, "SELECT * FROM app.bookings")
		deny(t, workerConn, "SELECT * FROM app.request_receipt")
		assertSQL(t, ctx, workerConn, `SELECT patient_email = 'patient@example.test' FROM app.clinic_mail_source WHERE id = $1`, bookingID)
		assertSQL(t, ctx, workerConn, `SELECT status = 'pending' AND attempt_count = 0 FROM app.mail_deliveries WHERE delivery_id = $1`, deliveryID)

		admin := connect(t, c.AdminDSN("clinic"))
		sql(t, admin, "GRANT INSERT (status) ON app.mail_deliveries TO clinic_worker")
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("expected ErrPostconditions after worker INSERT(status), got %v", err)
		}
		sql(t, admin, "REVOKE INSERT (status) ON app.mail_deliveries FROM clinic_worker")
		reapplied, err = migrate.Run(ctx, opts)
		check(t, err)
		if reapplied != 0 {
			t.Fatalf("reapplied after restore=%d, want 0", reapplied)
		}
	})

	t.Run("worker_only_custom_owner", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00002_mail_deliveries.sql"), platformSchema(t, "mail", "enqueue", "schema.sql"))
		write(t, filepath.Join(migDir, "00003_mail_recovery.sql"), platformSchema(t, "mail", "recover", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, `SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL;
`)

		c.Prepare(t, "mailer", "worker")
		admin := connect(t, c.AdminDSN("mailer"))
		sql(t, admin, "CREATE ROLE mailer_app LOGIN")
		opts := migrate.Options{
			Owner:      "mailer",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("mailer_migrator"),
		}
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 3 {
			t.Fatalf("applied=%d, want 3", applied)
		}
		reapplied, err := migrate.Run(ctx, opts)
		check(t, err)
		if reapplied != 0 {
			t.Fatalf("reapplied=%d, want 0", reapplied)
		}
		assert(t, admin, "SELECT NOT has_any_column_privilege('mailer_app', 'app.mail_deliveries', 'SELECT,INSERT,UPDATE') AND NOT has_any_column_privilege('mailer_app', 'app.river_job', 'SELECT,INSERT,UPDATE')")

		t.Run("reordered_recovery_columns", func(t *testing.T) {
			sql(t, admin, "ALTER TABLE app.mail_delivery_recovery DROP COLUMN river_job_id, ADD COLUMN river_job_id bigint")
			_, err := migrate.Run(ctx, opts)
			check(t, err)
		})

		sql(t, admin, "GRANT INSERT (status) ON app.mail_deliveries TO mailer_worker")
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("expected ErrPostconditions after mailer_worker INSERT(status), got %v", err)
		}
		sql(t, admin, "REVOKE INSERT (status) ON app.mail_deliveries FROM mailer_worker")
		sql(t, admin, "GRANT SELECT ON app.mail_deliveries TO mailer_app")
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("expected ErrPostconditions after rogue mailer_app SELECT, got %v", err)
		}
		sql(t, admin, "REVOKE SELECT ON app.mail_deliveries FROM mailer_app")
		reapplied, err = migrate.Run(ctx, opts)
		check(t, err)
		if reapplied != 0 {
			t.Fatalf("reapplied after restore=%d, want 0", reapplied)
		}
	})

	t.Run("missing_deliveries_table_when_recovery_present_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00002_recovery_only.sql"), `-- +goose Up
CREATE TABLE app.mail_delivery_recovery (decision_id uuid PRIMARY KEY);
GRANT SELECT, INSERT ON app.mail_delivery_recovery TO reconly_worker;
`)
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT true;\n")

		c.Prepare(t, "reconly", "worker")
		opts := migrate.Options{
			Owner:      "reconly",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("reconly_migrator"),
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("missing mail_deliveries: got err=%v, want ErrPostconditions", err)
		}
	})

	t.Run("generated_mail_column_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		badDeliveries := strings.Replace(
			platformSchema(t, "mail", "enqueue", "schema.sql"),
			"status text NOT NULL DEFAULT 'pending'",
			"status text NOT NULL GENERATED ALWAYS AS ('pending'::text) STORED",
			1,
		)
		write(t, filepath.Join(migDir, "00001_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00002_mail_deliveries.sql"), badDeliveries)
		write(t, filepath.Join(migDir, "00003_mail_recovery.sql"), platformSchema(t, "mail", "recover", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT true;\n")

		c.Prepare(t, "genmail", "worker")
		opts := migrate.Options{
			Owner:      "genmail",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("genmail_migrator"),
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("generated status column: got err=%v, want ErrPostconditions", err)
		}
	})

	t.Run("receipt_independent_postconditions", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_receipt.sql"), platformSchema(t, "idempotency", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT to_regclass('app.request_receipt') IS NOT NULL;\n")

		c.Prepare(t, "recchk", "app,worker")
		opts := migrate.Options{
			Owner:      "recchk",
			Roles:      []string{"app", "worker"},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("recchk_migrator"),
		}
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 1 {
			t.Fatalf("applied=%d, want 1", applied)
		}

		admin := connect(t, c.AdminDSN("recchk"))
		for _, tc := range []struct {
			name    string
			apply   []string
			restore []string
		}{
			{
				name:    "worker_select",
				apply:   []string{"GRANT SELECT ON app.request_receipt TO recchk_worker"},
				restore: []string{"REVOKE SELECT ON app.request_receipt FROM recchk_worker"},
			},
			{
				name:    "app_update_response",
				apply:   []string{"GRANT UPDATE (response) ON app.request_receipt TO recchk_app"},
				restore: []string{"REVOKE UPDATE (response) ON app.request_receipt FROM recchk_app"},
			},
			{
				name:    "app_references",
				apply:   []string{"GRANT REFERENCES ON app.request_receipt TO recchk_app"},
				restore: []string{"REVOKE REFERENCES ON app.request_receipt FROM recchk_app"},
			},
			{
				name:    "app_grant_option",
				apply:   []string{"GRANT SELECT ON app.request_receipt TO recchk_app WITH GRANT OPTION"},
				restore: []string{"REVOKE GRANT OPTION FOR SELECT ON app.request_receipt FROM recchk_app"},
			},
			{
				name:    "public_select",
				apply:   []string{"GRANT SELECT ON app.request_receipt TO PUBLIC"},
				restore: []string{"REVOKE SELECT ON app.request_receipt FROM PUBLIC"},
			},
			{
				name:    "missing_insert",
				apply:   []string{"REVOKE INSERT ON app.request_receipt FROM recchk_app"},
				restore: []string{"GRANT INSERT ON app.request_receipt TO recchk_app"},
			},
			{
				name:    "extra_unique_index",
				apply:   []string{"SET ROLE recchk_migrator; CREATE UNIQUE INDEX receipt_global_key ON app.request_receipt (idempotency_key); RESET ROLE"},
				restore: []string{"DROP INDEX app.receipt_global_key"},
			},
			{
				name:    "exclude_key_across_scopes",
				apply:   []string{"ALTER TABLE app.request_receipt ADD CONSTRAINT global_key EXCLUDE USING btree (idempotency_key WITH =)"},
				restore: []string{"ALTER TABLE app.request_receipt DROP CONSTRAINT global_key"},
			},
			{
				name: "weakened_pk",
				apply: []string{
					"ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, idempotency_key)",
				},
				restore: []string{
					"ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)",
				},
			},
			{
				name:    "dropped_default",
				apply:   []string{"ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT"},
				restore: []string{"ALTER TABLE app.request_receipt ALTER COLUMN accepted_at SET DEFAULT clock_timestamp()"},
			},
			{
				name:    "truncated_accepted_at_typmod",
				apply:   []string{"ALTER TABLE app.request_receipt ALTER COLUMN accepted_at TYPE timestamptz(0)"},
				restore: []string{"ALTER TABLE app.request_receipt ALTER COLUMN accepted_at TYPE timestamptz"},
			},
			{
				name:    "dropped_operation_check",
				apply:   []string{"ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_operation_check"},
				restore: []string{"ALTER TABLE app.request_receipt ADD CONSTRAINT request_receipt_operation_check CHECK (operation <> '')"},
			},
			{
				name:    "extra_not_null_column_without_default",
				apply:   []string{"ALTER TABLE app.request_receipt ADD COLUMN extra text NOT NULL"},
				restore: []string{"ALTER TABLE app.request_receipt DROP COLUMN extra"},
			},
			{
				name: "not_valid_not_null_response",
				apply: []string{
					"ALTER TABLE app.request_receipt ALTER COLUMN response DROP NOT NULL",
					"ALTER TABLE app.request_receipt ADD CONSTRAINT receipt_response_nn NOT NULL response NOT VALID",
				},
				restore: []string{
					"ALTER TABLE app.request_receipt VALIDATE CONSTRAINT receipt_response_nn",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, stmt := range tc.apply {
					sql(t, admin, stmt)
				}
				if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
					t.Fatalf("receipt mutation %s: got err=%v, want ErrPostconditions", tc.name, err)
				}
				for _, stmt := range tc.restore {
					sql(t, admin, stmt)
				}
				reapplied, err := migrate.Run(ctx, opts)
				check(t, err)
				if reapplied != 0 {
					t.Fatalf("receipt restore %s: got applied=%d, want 0", tc.name, reapplied)
				}
			})
		}
	})

	t.Run("receipt_worker_only_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_receipt.sql"), `-- +goose Up
CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);
GRANT SELECT, INSERT ON app.request_receipt TO recwork_worker;
`)
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT to_regclass('app.request_receipt') IS NOT NULL;\n")

		c.Prepare(t, "recwork", "worker")
		opts := migrate.Options{
			Owner:      "recwork",
			Roles:      []string{"worker"},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("recwork_migrator"),
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("receipt on worker-only profile: got err=%v, want ErrPostconditions", err)
		}
		admin := connect(t, c.AdminDSN("recwork"))
		sql(t, admin, "REVOKE SELECT, INSERT ON app.request_receipt FROM recwork_worker")
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("ungranted receipt on worker-only profile: got err=%v, want ErrPostconditions", err)
		}
	})

	t.Run("generated_receipt_column_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		badReceipt := strings.Replace(
			platformSchema(t, "idempotency", "schema.sql"),
			"comparison_version bigint NOT NULL CHECK (comparison_version > 0)",
			"comparison_version bigint NOT NULL GENERATED ALWAYS AS (1) STORED CHECK (comparison_version > 0)",
			1,
		)
		write(t, filepath.Join(migDir, "00001_receipt.sql"), badReceipt)
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT to_regclass('app.request_receipt') IS NOT NULL;\n")

		c.Prepare(t, "genrec", "app")
		opts := migrate.Options{
			Owner:      "genrec",
			Roles:      []string{"app"},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("genrec_migrator"),
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("generated receipt column: got err=%v, want ErrPostconditions", err)
		}
	})

	t.Run("idempotency_schema_rejects_cluster_global_app_without_usage", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_receipt.sql"), platformSchema(t, "idempotency", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT to_regclass('app.request_receipt') IS NOT NULL;\n")

		c.Prepare(t, "recstray", "worker")
		admin := connect(t, c.AdminDSN("recstray"))
		sql(t, admin, "CREATE ROLE recstray_app NOLOGIN")
		opts := migrate.Options{
			Owner:      "recstray",
			Roles:      []string{"worker"},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("recstray_migrator"),
		}
		_, err := migrate.Run(ctx, opts)
		if err == nil || errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("receipt schema without app USAGE: got err=%v, want DDL failure before postconditions", err)
		}
		assertSQL(t, ctx, admin, `SELECT to_regclass('app.request_receipt') IS NULL`)
	})

	t.Run("missing_recovery_table_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00002_mail_deliveries.sql"), platformSchema(t, "mail", "enqueue", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT true;\n")

		c.Prepare(t, "mailonly", "worker")
		opts := migrate.Options{
			Owner:      "mailonly",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("mailonly_migrator"),
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("missing mail_delivery_recovery: got err=%v, want ErrPostconditions", err)
		}
	})

	t.Run("mail_table_without_river_rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			owner string
			sql   string
		}{
			{
				name:  "deliveries_only",
				owner: "norivdel",
				sql:   platformSchema(t, "mail", "enqueue", "schema.sql"),
			},
			{
				name:  "recovery_only",
				owner: "norivrec",
				sql:   "-- +goose Up\nCREATE TABLE app.mail_delivery_recovery (decision_id uuid PRIMARY KEY);\n",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				migDir := filepath.Join(root, "migrations")
				check(t, os.MkdirAll(migDir, 0o755))

				write(t, filepath.Join(migDir, "00001_mail.sql"), tc.sql)
				verifyPath := filepath.Join(root, "verify.sql")
				write(t, verifyPath, "SELECT true;\n")

				c.Prepare(t, tc.owner, "worker")
				opts := migrate.Options{
					Owner:      tc.owner,
					Roles:      []string{"worker"},
					Dir:        migDir,
					VerifyFile: verifyPath,
					Config:     c.Config(tc.owner + "_migrator"),
				}
				if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
					t.Fatalf("mail table %s without River: got err=%v, want ErrPostconditions", tc.name, err)
				}
			})
		}
	})

	t.Run("verify_postconditions_rejects_invalid_roles_live_tx", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		write(t, filepath.Join(migDir, "00001_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
		write(t, filepath.Join(migDir, "00002_mail_deliveries.sql"), platformSchema(t, "mail", "enqueue", "schema.sql"))
		write(t, filepath.Join(migDir, "00003_mail_recovery.sql"), platformSchema(t, "mail", "recover", "schema.sql"))
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT true;\n")

		c.Prepare(t, "badroles", "app,worker")
		_, err := migrate.Run(ctx, migrate.Options{
			Owner:      "badroles",
			Roles:      []string{"app", "worker"},
			River:      jobsmigrate.River{},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("badroles_migrator"),
		})
		check(t, err)

		admin := connect(t, c.AdminDSN("badroles"))
		sql(t, admin, "CREATE ROLE badroles_extra NOLOGIN")

		db, err := dbsql.Open("pgx", c.DSN("badroles_migrator"))
		check(t, err)
		t.Cleanup(func() { _ = db.Close() })

		for _, tc := range []struct {
			name  string
			roles []string
			setup []string
		}{
			{
				name:  "nil",
				roles: nil,
				setup: []string{"REVOKE ALL ON app.mail_deliveries, app.mail_delivery_recovery FROM badroles_app, badroles_worker, badroles_extra"},
			},
			{
				name:  "empty",
				roles: []string{},
				setup: []string{"REVOKE ALL ON app.mail_deliveries, app.mail_delivery_recovery FROM badroles_app, badroles_worker, badroles_extra"},
			},
			{
				name:  "app_only",
				roles: []string{"app"},
				setup: []string{
					"REVOKE ALL ON app.mail_deliveries, app.mail_delivery_recovery FROM badroles_app, badroles_worker, badroles_extra",
					"GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO badroles_app",
				},
			},
			{
				name:  "reversed",
				roles: []string{"worker", "app"},
				setup: []string{
					"REVOKE ALL ON app.mail_deliveries, app.mail_delivery_recovery FROM badroles_app, badroles_worker, badroles_extra",
					"GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO badroles_app, badroles_worker",
					"GRANT SELECT, UPDATE (status, dedupe_scope, request_sha256, active_attempt_id, attempt_count, first_attempted_at, last_attempted_at, uncertain_since, provider_name, provider_message_id, provider_replayed, cancel_reason, last_error_code, river_job_id, accepted_at, finalized_at) ON app.mail_deliveries TO badroles_worker",
					"GRANT SELECT, INSERT ON app.mail_delivery_recovery TO badroles_worker",
				},
			},
			{
				name:  "extra_role",
				roles: []string{"worker", "extra"},
				setup: []string{
					"REVOKE ALL ON app.mail_deliveries, app.mail_delivery_recovery FROM badroles_app, badroles_worker, badroles_extra",
					"GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO badroles_worker, badroles_extra",
					"GRANT SELECT, UPDATE (status, dedupe_scope, request_sha256, active_attempt_id, attempt_count, first_attempted_at, last_attempted_at, uncertain_since, provider_name, provider_message_id, provider_replayed, cancel_reason, last_error_code, river_job_id, accepted_at, finalized_at) ON app.mail_deliveries TO badroles_worker",
					"GRANT SELECT, INSERT ON app.mail_delivery_recovery TO badroles_worker",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, stmt := range tc.setup {
					sql(t, admin, stmt)
				}
				tx, err := db.BeginTx(ctx, &dbsql.TxOptions{ReadOnly: true})
				check(t, err)
				defer func() { _ = tx.Rollback() }()
				err = (jobsmigrate.River{}).VerifyPostconditions(ctx, tx, migrate.Profile{Roles: tc.roles})
				if !errors.Is(err, migrate.ErrPostconditions) {
					t.Fatalf("VerifyPostconditions(%v) = %v, want ErrPostconditions", tc.roles, err)
				}
			})
		}
	})

	t.Run("receipt_strict_status_allowed_and_missing_check_rejected", func(t *testing.T) {
		root := t.TempDir()
		migDir := filepath.Join(root, "migrations")
		check(t, os.MkdirAll(migDir, 0o755))

		receiptSQL := strings.Replace(
			platformSchema(t, "idempotency", "schema.sql"),
			"CHECK (http_status BETWEEN 200 AND 299)",
			"CHECK (http_status = 201)",
			1,
		)
		write(t, filepath.Join(migDir, "00001_receipt.sql"), receiptSQL)
		verifyPath := filepath.Join(root, "verify.sql")
		write(t, verifyPath, "SELECT to_regclass('app.request_receipt') IS NOT NULL;\n")

		c.Prepare(t, "receipts", "app")
		opts := migrate.Options{
			Owner:      "receipts",
			Roles:      []string{"app"},
			Dir:        migDir,
			VerifyFile: verifyPath,
			Config:     c.Config("receipts_migrator"),
		}
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 1 {
			t.Fatalf("applied=%d, want 1", applied)
		}

		admin := connect(t, c.AdminDSN("receipts"))
		sql(t, admin, "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_http_status_check")
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("dropped http_status check: got err=%v, want ErrPostconditions", err)
		}
		sql(t, admin, "ALTER TABLE app.request_receipt ADD CONSTRAINT request_receipt_http_status_check CHECK (http_status = 201)")
		reapplied, err := migrate.Run(ctx, opts)
		check(t, err)
		if reapplied != 0 {
			t.Fatalf("reapplied=%d, want 0", reapplied)
		}
	})
}

func TestPopulatedMailUpgradeInterruption(t *testing.T) {
	c := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	root := t.TempDir()
	migDir := filepath.Join(root, "migrations")
	check(t, os.MkdirAll(migDir, 0o755))

	write(t, filepath.Join(migDir, "00001_bookings.sql"), `-- +goose Up
CREATE TABLE app.bookings (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    clinic_id uuid NOT NULL CHECK (clinic_id <> '00000000-0000-0000-0000-000000000000'),
    patient_email text NOT NULL CHECK (patient_email <> '')
);
GRANT SELECT (id, clinic_id), INSERT (id, clinic_id, patient_email) ON app.bookings TO orders_app;
`)
	write(t, filepath.Join(migDir, "00002_request_receipt.sql"), platformSchema(t, "idempotency", "schema.sql"))
	write(t, filepath.Join(migDir, "00003_river.sql"), platformSchema(t, "jobs", "migrate", "schema.sql"))
	write(t, filepath.Join(migDir, "00004_mail_deliveries.sql"), platformSchema(t, "mail", "enqueue", "schema.sql"))
	write(t, filepath.Join(migDir, "00005_mail_recovery.sql"), platformSchema(t, "mail", "recover", "schema.sql"))
	write(t, filepath.Join(migDir, "00006_mail_source.sql"), `-- +goose Up
CREATE VIEW app.booking_mail_source AS
SELECT id, patient_email FROM app.bookings FOR SHARE;
GRANT SELECT ON app.booking_mail_source TO orders_worker;
`)
	write(t, filepath.Join(root, "verify.sql"), `SELECT to_regclass('app.request_receipt') IS NOT NULL
AND to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND has_table_privilege('orders_worker', 'app.booking_mail_source', 'SELECT')
AND NOT has_any_column_privilege('orders_worker', 'app.bookings', 'SELECT,INSERT,UPDATE');
`)

	c.Prepare(t, "orders", "app,worker")
	rev1 := strings.Repeat("1", 40)
	runV1 := ordersRelease(t, c, root, rev1)
	migration(t, runV1(), "applied=6")
	migration(t, runV1(), "applied=0")

	appPool := openPool(t, c, "orders_app")
	workerConn := connect(t, c.DSN("orders_worker"))
	admin := connect(t, c.AdminDSN("orders"))

	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	clinicID := uuid.Must(uuid.NewV7())
	pendingBooking := uuid.Must(uuid.NewV7())
	uncertainBooking := uuid.Must(uuid.NewV7())
	receiptScope := idempotency.Scope{
		TenantID:    clinicID.String(),
		PrincipalID: uuid.Must(uuid.NewV7()).String(),
		Operation:   "bookings.create",
		Key:         uuid.Must(uuid.NewV7()).String(),
	}
	var pendingDeliveryID, uncertainDeliveryID string
	check(t, pgx.BeginFunc(ctx, appPool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.bookings (id, clinic_id, patient_email) VALUES ($1, $2, 'pending@example.test')`, pendingBooking, clinicID); err != nil {
			return err
		}
		if _, inserted, err := idempotency.SaveTx(ctx, tx, receiptScope, idempotency.Receipt{
			ComparisonVersion: 1,
			Intent:            []byte(`{"slot":"slot-1"}`),
			ResponseVersion:   1,
			HTTPStatus:        201,
			Response:          []byte(`{"id":"` + pendingBooking.String() + `"}`),
		}); err != nil || !inserted {
			return errors.New("save receipt failed")
		}
		var created bool
		pendingDeliveryID, created, err = mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
			DeliveryKey:     "booking:" + pendingBooking.String(),
			SourceKind:      "booking",
			SourceID:        pendingBooking.String(),
			TemplateName:    "booking_confirmed",
			TemplateVersion: 1,
			SendBy:          time.Now().UTC().Add(2 * time.Hour),
		})
		if err != nil || !created {
			return errors.New("record pending mail failed")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.bookings (id, clinic_id, patient_email) VALUES ($1, $2, 'uncertain@example.test')`, uncertainBooking, clinicID); err != nil {
			return err
		}
		uncertainDeliveryID, created, err = mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
			DeliveryKey:     "booking:" + uncertainBooking.String(),
			SourceKind:      "booking",
			SourceID:        uncertainBooking.String(),
			TemplateName:    "booking_confirmed",
			TemplateVersion: 1,
			SendBy:          time.Now().UTC().Add(2 * time.Hour),
		})
		if err != nil || !created {
			return errors.New("record uncertain mail failed")
		}
		return nil
	}))

	reqHash := bytes.Repeat([]byte{0x5a}, 32)
	uncertainAt := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Microsecond)
	_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'uncertain',
			dedupe_scope = 'resend|https://api.resend.com|acct-clinic',
			request_sha256 = $2,
			attempt_count = 1,
			first_attempted_at = $3,
			last_attempted_at = $3,
			uncertain_since = $3,
			last_error_code = 'mail_unconfirmed'
		WHERE delivery_id = $1`, uncertainDeliveryID, reqHash, uncertainAt)
	check(t, err)

	reader := pgtest.DiagnosticReader(t, admin, "mail_backlog.sql", "river_backlog.sql", "request_receipt_by_op_ref.sql")
	_, err = reader.Exec(ctx, "SELECT set_config('app.op_ref', $1, false)", receiptScope.Ref())
	check(t, err)
	assertPreserved := func(t *testing.T) {
		t.Helper()
		assertSQL(t, ctx, reader, `SELECT NOT has_schema_privilege('app','USAGE')
			AND NOT has_schema_privilege('migrations','USAGE')
			AND NOT has_schema_privilege('diagnostics','CREATE')
			AND NOT has_table_privilege('diagnostics.mail_backlog','UPDATE,INSERT,DELETE')
			AND (SELECT count(*) = 1 FROM diagnostics.request_receipt_by_op_ref WHERE http_status = 201)
			AND (SELECT count(*) = 2 AND count(matched_job_id) = 2
				FROM diagnostics.mail_backlog
				WHERE (delivery_id = $1 AND status = 'pending' AND NOT had_uncertain)
				OR (delivery_id = $2 AND status = 'uncertain' AND had_uncertain))
			AND (SELECT job_count = 2 FROM diagnostics.river_backlog WHERE queue = 'mail')`,
			pendingDeliveryID, uncertainDeliveryID)
		saved, err := idempotency.Lookup(ctx, appPool, receiptScope)
		check(t, err)
		var resp struct {
			ID string `json:"id"`
		}
		check(t, json.Unmarshal(saved.Response, &resp))
		if saved.HTTPStatus != 201 || resp.ID != pendingBooking.String() {
			t.Fatalf("unexpected receipt after upgrade step: status=%d resp=%s", saved.HTTPStatus, saved.Response)
		}
		assertSQL(t, ctx, admin, `SELECT status = 'pending' AND attempt_count = 0 AND uncertain_since IS NULL
			FROM app.mail_deliveries WHERE delivery_id = $1`, pendingDeliveryID)
		assertSQL(t, ctx, admin, `SELECT status = 'uncertain' AND attempt_count = 1 AND uncertain_since = $2
			AND dedupe_scope = 'resend|https://api.resend.com|acct-clinic' AND request_sha256 = $3
			AND last_error_code = 'mail_unconfirmed'
			FROM app.mail_deliveries WHERE delivery_id = $1`, uncertainDeliveryID, uncertainAt, reqHash)
		assertSQL(t, ctx, admin, `SELECT count(*) = 2 FROM app.river_job WHERE queue = 'mail' AND kind = 'mail_send_v1'`)
	}
	assertPreserved(t)
	migration(t, runV1(), "applied=0")

	write(t, filepath.Join(migDir, "00007_bookings_clinic_idx.sql"), `-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS bookings_clinic_idx ON app.bookings (clinic_id);
`)
	write(t, filepath.Join(migDir, "00008_audit_note.sql"), `-- +goose Up
CREATE TABLE app.booking_notes (
    booking_id uuid PRIMARY KEY REFERENCES app.bookings (id),
    note text NOT NULL DEFAULT ''
);
GRANT SELECT, INSERT ON app.booking_notes TO orders_app;
`)
	write(t, filepath.Join(root, "verify.sql"), `SELECT to_regclass('app.request_receipt') IS NOT NULL
AND to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND to_regclass('app.bookings_clinic_idx') IS NOT NULL
AND has_table_privilege('orders_app', 'app.booking_notes', 'SELECT')
AND has_table_privilege('orders_app', 'app.booking_notes', 'INSERT')
AND has_table_privilege('orders_worker', 'app.booking_mail_source', 'SELECT')
AND NOT has_any_column_privilege('orders_worker', 'app.bookings', 'SELECT,INSERT,UPDATE');
`)

	rev2 := strings.Repeat("2", 40)
	runV2 := ordersRelease(t, c, root, rev2)

	blocker := connect(t, c.DSN("orders_app"))
	blockerTx, err := blocker.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	check(t, err)
	var cnt int
	check(t, blockerTx.QueryRow(ctx, `SELECT count(*) FROM app.bookings`).Scan(&cnt))

	cmd := runV2()
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	check(t, cmd.Start())
	pid := waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity
		WHERE usename = 'orders_migrator' AND wait_event = 'virtualxid' AND query LIKE '%bookings_clinic_idx%'`)
	assert(t, admin, fmt.Sprintf("SELECT pg_terminate_backend(%d, 1000)", pid))
	if cmd.Wait() == nil || !strings.Contains(out.String(), "migration_session") {
		t.Fatalf("expected migration_session after concurrent index interrupt, got: %s", out.String())
	}
	check(t, blockerTx.Rollback(ctx))

	assert(t, admin, `SELECT (SELECT count(*) = 8 FROM migrations.release_file)
		AND (SELECT max(version_id) = 6 FROM migrations.goose_db_version)
		AND EXISTS (SELECT FROM pg_catalog.pg_index i
			WHERE i.indexrelid = to_regclass('app.bookings_clinic_idx')
				AND NOT i.indisvalid AND i.indisready)
		AND to_regclass('app.booking_notes') IS NULL`)
	assertPreserved(t)

	migration(t, runV2(), "migration_history")

	migrator := connect(t, c.DSN("orders_migrator"))
	sql(t, migrator, "DROP INDEX CONCURRENTLY app.bookings_clinic_idx")

	sql(t, admin, observeDDL)
	sql(t, admin, "INSERT INTO public.barrier VALUES ('create table app.booking_notes')")
	cmd2 := runV2()
	var out2 bytes.Buffer
	cmd2.Stdout, cmd2.Stderr = &out2, &out2
	check(t, cmd2.Start())
	pid2 := waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND wait_event='PgSleep'`)
	assert(t, admin, fmt.Sprintf("SELECT pg_terminate_backend(%d, 1000)", pid2))
	if cmd2.Wait() == nil || !strings.Contains(out2.String(), "migration_session") {
		t.Fatalf("expected migration_session after transactional DDL interrupt, got: %s", out2.String())
	}
	sql(t, admin, "DELETE FROM public.barrier")

	assert(t, admin, `SELECT (SELECT max(version_id) = 7 FROM migrations.goose_db_version)
		AND EXISTS (SELECT FROM pg_catalog.pg_index i
			WHERE i.indexrelid = to_regclass('app.bookings_clinic_idx')
				AND i.indisvalid AND i.indisready)
		AND to_regclass('app.booking_notes') IS NULL`)
	assertPreserved(t)

	migration(t, runV2(), "applied=1")
	migration(t, runV2(), "applied=0")
	assertPreserved(t)

	write(t, filepath.Join(migDir, "00009_excessive_worker_grant.sql"), `-- +goose Up
GRANT INSERT (status) ON app.mail_deliveries TO orders_worker;
`)
	rev3 := strings.Repeat("3", 40)
	runV3 := ordersRelease(t, c, root, rev3)
	migration(t, runV3(), "migration_postconditions")

	assert(t, admin, `SELECT (SELECT max(version_id) = 9 FROM migrations.goose_db_version)
		AND has_column_privilege('orders_worker', 'app.mail_deliveries', 'status', 'INSERT')`)
	assertPreserved(t)

	write(t, filepath.Join(migDir, "00009_excessive_worker_grant.sql"), "-- +goose Up\nSELECT 1;\n")
	rev3Edited := strings.Repeat("4", 40)
	migration(t, ordersRelease(t, c, root, rev3Edited)(), "migration_history")

	write(t, filepath.Join(migDir, "00009_excessive_worker_grant.sql"), `-- +goose Up
GRANT INSERT (status) ON app.mail_deliveries TO orders_worker;
`)
	write(t, filepath.Join(migDir, "00010_revoke_excessive_worker_grant.sql"), `-- +goose Up
REVOKE INSERT (status) ON app.mail_deliveries FROM orders_worker;
`)
	rev4 := strings.Repeat("5", 40)
	runV4 := ordersRelease(t, c, root, rev4)
	migration(t, runV4(), "applied=1")
	migration(t, runV4(), "applied=0")
	assert(t, admin, `SELECT NOT has_column_privilege('orders_worker', 'app.mail_deliveries', 'status', 'INSERT')`)
	assertPreserved(t)
}
