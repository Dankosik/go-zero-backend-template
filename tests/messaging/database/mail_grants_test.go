//go:build integration

package database_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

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
	name, owner, roles, dir, verifyFile, extension, inserter, worker string
	roleList                                                         []string
}

func mailSchemaVariants() []mailSchemaVariant {
	return []mailSchemaVariant{
		{
			name: "booking_jobs", owner: "booking", roles: "app,worker", roleList: []string{"app", "worker"},
			dir: "../../../examples/booking/migrations", verifyFile: "../../../examples/booking/verify.sql",
			extension: "../../../examples/booking/jobs", inserter: "booking_app", worker: "booking_worker",
		},
		{
			name: "invitations_jobs", owner: "invitations", roles: "app,worker", roleList: []string{"app", "worker"},
			dir: "../../../examples/invitations/migrations", verifyFile: "../../../examples/invitations/verify.sql",
			extension: "../../../examples/invitations/jobs", inserter: "invitations_app", worker: "invitations_worker",
		},
		{
			name: "invitations_event_mail", owner: "mail", roles: "worker", roleList: []string{"worker"},
			dir: eventMailRoot + "/migrations", verifyFile: eventMailRoot + "/verify.sql",
			inserter: "mail_worker", worker: "mail_worker",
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

type postconditionMutation struct {
	name, apply, restore string
}

func assertPostconditionMutations(t *testing.T, ctx context.Context, admin *pgx.Conn, opts migrate.Options, cases []postconditionMutation) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql(t, admin, tc.apply)
			restored := false
			defer func() {
				if !restored {
					sqlCleanup(t, admin, tc.restore)
				}
			}()
			if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
				t.Fatalf("mutation %s: got err=%v, want ErrPostconditions", tc.name, err)
			}
			sql(t, admin, tc.restore)
			restored = true
			reapplied, err := migrate.Run(ctx, opts)
			check(t, err)
			if reapplied != 0 {
				t.Fatalf("restore %s: got applied=%d, want 0", tc.name, reapplied)
			}
		})
	}
}

func preparePortable(t *testing.T, c *pgtest.Cluster, owner, roles string, withRiver bool, verifySQL string, files map[string]string) migrate.Options {
	t.Helper()
	root := t.TempDir()
	migDir := filepath.Join(root, "migrations")
	check(t, os.MkdirAll(migDir, 0o755))
	for name, body := range files {
		write(t, filepath.Join(migDir, name), body)
	}
	verifyPath := filepath.Join(root, "verify.sql")
	write(t, verifyPath, verifySQL)
	c.Prepare(t, owner, roles)
	opts := migrate.Options{
		Owner: owner, Roles: strings.Split(roles, ","),
		Dir: migDir, VerifyFile: verifyPath, Config: c.Config(owner + "_migrator"),
	}
	if withRiver {
		opts.River = jobsmigrate.River{}
	}
	return opts
}

func TestMailAndReceiptPostconditions(t *testing.T) {
	c := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	for _, variant := range mailSchemaVariants() {
		t.Run(variant.name, func(t *testing.T) {
			c.Prepare(t, variant.owner, variant.roles)
			opts := migrate.Options{
				Owner: variant.owner, Roles: variant.roleList, River: jobsmigrate.River{},
				Dir: variant.dir, VerifyFile: variant.verifyFile, Extension: variant.extension,
				Config: c.Config(variant.owner + "_migrator"),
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

			if variant.owner == "invitations" {
				assertPostconditionMutations(t, ctx, admin, opts, []postconditionMutation{
					{"worker_extra_insert_status", "GRANT INSERT (status) ON app.mail_deliveries TO invitations_worker", "REVOKE INSERT (status) ON app.mail_deliveries FROM invitations_worker"},
					{"worker_missing_update_status", "REVOKE UPDATE (status) ON app.mail_deliveries FROM invitations_worker", "GRANT UPDATE (status) ON app.mail_deliveries TO invitations_worker"},
					{"worker_extra_delete_mail_deliveries", "GRANT DELETE ON app.mail_deliveries TO invitations_worker", "REVOKE DELETE ON app.mail_deliveries FROM invitations_worker"},
					{"worker_grant_option_update_status", "GRANT UPDATE (status) ON app.mail_deliveries TO invitations_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR UPDATE (status) ON app.mail_deliveries FROM invitations_worker"},
					{"public_select_mail_deliveries", "GRANT SELECT ON app.mail_deliveries TO PUBLIC", "REVOKE SELECT ON app.mail_deliveries FROM PUBLIC"},
					{"worker_missing_insert_recovery", "REVOKE INSERT ON app.mail_delivery_recovery FROM invitations_worker", "GRANT INSERT ON app.mail_delivery_recovery TO invitations_worker"},
					{"app_missing_insert_send_by", "REVOKE INSERT (send_by) ON app.mail_deliveries FROM invitations_app", "GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app"},
					{"app_extra_select_mail_deliveries", "GRANT SELECT ON app.mail_deliveries TO invitations_app", "REVOKE SELECT ON app.mail_deliveries FROM invitations_app"},
					{"rename_open_index", "ALTER INDEX app.mail_deliveries_open_idx RENAME TO mail_deliveries_open_gone", "ALTER INDEX app.mail_deliveries_open_gone RENAME TO mail_deliveries_open_idx"},
					{
						"non_unique_closed_once_index",
						"DROP INDEX app.mail_delivery_recovery_closed_once; SET ROLE invitations_migrator; CREATE INDEX mail_delivery_recovery_closed_once ON app.mail_delivery_recovery (delivery_id) WHERE action IN ('dispose', 'reissue'); RESET ROLE",
						"DROP INDEX app.mail_delivery_recovery_closed_once; SET ROLE invitations_migrator; CREATE UNIQUE INDEX mail_delivery_recovery_closed_once ON app.mail_delivery_recovery (delivery_id) WHERE action IN ('dispose', 'reissue'); RESET ROLE",
					},
					{"drop_delivery_key_unique", "ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_deliveries_delivery_key_key", "ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_deliveries_delivery_key_key UNIQUE (delivery_key)"},
					{"exclude_second_delivery_for_source", "ALTER TABLE app.mail_deliveries ADD CONSTRAINT one_per_source EXCLUDE USING btree (source_id WITH =)", "ALTER TABLE app.mail_deliveries DROP CONSTRAINT one_per_source"},
					{"drop_attempt_count_default", "ALTER TABLE app.mail_deliveries ALTER COLUMN attempt_count DROP DEFAULT", "ALTER TABLE app.mail_deliveries ALTER COLUMN attempt_count SET DEFAULT 0"},
					{"truncate_uncertain_since_typmod", "ALTER TABLE app.mail_deliveries ALTER COLUMN uncertain_since TYPE timestamptz(0)", "ALTER TABLE app.mail_deliveries ALTER COLUMN uncertain_since TYPE timestamptz"},
					{"drop_recovery_replacement_fk", "ALTER TABLE app.mail_delivery_recovery DROP CONSTRAINT mail_delivery_recovery_replacement_delivery_id_fkey", "ALTER TABLE app.mail_delivery_recovery ADD CONSTRAINT mail_delivery_recovery_replacement_delivery_id_fkey FOREIGN KEY (replacement_delivery_id) REFERENCES app.mail_deliveries (delivery_id)"},
					{"drop_recovery_action_check", "ALTER TABLE app.mail_delivery_recovery DROP CONSTRAINT mail_delivery_recovery_action_check", "ALTER TABLE app.mail_delivery_recovery ADD CONSTRAINT mail_delivery_recovery_action_check CHECK (action IN ('retry', 'retry_idempotent', 'confirm_accepted', 'dispose', 'reissue'))"},
					{
						"not_valid_not_null_send_by",
						"ALTER TABLE app.mail_deliveries ALTER COLUMN send_by DROP NOT NULL; ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_send_by_nn NOT NULL send_by NOT VALID",
						"ALTER TABLE app.mail_deliveries VALIDATE CONSTRAINT mail_send_by_nn",
					},
					{"extra_unique_index_mail_deliveries", "SET ROLE invitations_migrator; CREATE UNIQUE INDEX mail_deliveries_extra_uidx ON app.mail_deliveries (source_kind, source_id); RESET ROLE", "DROP INDEX app.mail_deliveries_extra_uidx"},
				})

				t.Run("drop_pending_invariant_constraint", func(t *testing.T) {
					var conName string
					check(t, admin.QueryRow(ctx, `SELECT conname FROM pg_catalog.pg_constraint
						WHERE conrelid = 'app.mail_deliveries'::regclass
							AND contype = 'c'
							AND pg_get_constraintdef(oid) = $1`, pendingConstraintDef).Scan(&conName))
					sql(t, admin, `ALTER TABLE app.mail_deliveries DROP CONSTRAINT "`+conName+`"`)
					restoreStmt := `ALTER TABLE app.mail_deliveries ADD CONSTRAINT "` + conName + `" CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL))`
					restored := false
					defer func() {
						if !restored {
							sqlCleanup(t, admin, restoreStmt)
						}
					}()
					if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("dropping pending invariant: got err=%v, want ErrPostconditions", err)
					}
					sql(t, admin, restoreStmt)
					restored = true
					reapplied, err := migrate.Run(ctx, opts)
					check(t, err)
					if reapplied != 0 {
						t.Fatalf("restore pending invariant: got applied=%d, want 0", reapplied)
					}
				})
			}

			t.Run("two_notices_for_one_source", func(t *testing.T) {
				writer := connect(t, c.DSN(variant.inserter))
				if variant.inserter != variant.worker {
					deny(t, writer, "SELECT delivery_key FROM app.mail_deliveries")
				}
				inserter, err := jobenqueue.NewInserter()
				check(t, err)
				source := uuid.New().String()
				sendBy := time.Now().UTC().Add(time.Hour)
				for _, notice := range []struct {
					kind    string
					created bool
				}{{"confirmation", true}, {"confirmation", false}, {"cancellation", true}} {
					check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error {
						_, created, err := mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
							DeliveryKey: notice.kind + ":" + source, SourceKind: notice.kind, SourceID: source,
							TemplateName: notice.kind, TemplateVersion: 1, SendBy: sendBy,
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

	receiptSQL := platformSchema(t, "idempotency", "schema.sql")
	riverSQL := platformSchema(t, "jobs", "migrate", "schema.sql")
	mailDeliveriesSQL := platformSchema(t, "mail", "enqueue", "schema.sql")
	mailRecoverySQL := platformSchema(t, "mail", "recover", "schema.sql")

	t.Run("app_and_worker_custom_owner", func(t *testing.T) {
		opts := preparePortable(t, c, "clinic", "app,worker", true, `SELECT to_regclass('app.request_receipt') IS NOT NULL
AND to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
AND has_table_privilege('clinic_worker', 'app.clinic_mail_source', 'SELECT')
AND NOT has_any_column_privilege('clinic_worker', 'app.bookings', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('clinic_worker', 'app.bookings', 'DELETE,TRUNCATE');
`, map[string]string{
			"00001_clinic.sql": `-- +goose Up
CREATE TABLE app.bookings (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    patient_email text NOT NULL CHECK (patient_email <> '')
);
GRANT SELECT (id), INSERT (id, patient_email) ON app.bookings TO clinic_app;
`,
			"00002_request_receipt.sql": receiptSQL,
			"00003_river.sql":           riverSQL,
			"00004_mail_deliveries.sql": mailDeliveriesSQL,
			"00005_mail_recovery.sql":   mailRecoverySQL,
			"00006_mail_source.sql": `-- +goose Up
CREATE VIEW app.clinic_mail_source AS
SELECT id, patient_email FROM app.bookings FOR SHARE;
GRANT SELECT ON app.clinic_mail_source TO clinic_worker;
`,
		})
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
		bookingID := uuid.NewV7()
		scope := idempotency.Scope{
			TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
			Operation: "clinic.book", Key: uuid.NewV7().String(),
		}
		var deliveryID string
		check(t, pgx.BeginFunc(ctx, appPool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.bookings (id, patient_email) VALUES ($1, $2)`, bookingID, "patient@example.test"); err != nil {
				return err
			}
			if _, inserted, err := idempotency.SaveTx(ctx, tx, scope, idempotency.Receipt{
				ComparisonVersion: 1, Intent: []byte(`{"slot":"s1"}`),
				ResponseVersion: 1, HTTPStatus: 201, Response: []byte(`{"id":"` + bookingID.String() + `"}`),
			}); err != nil || !inserted {
				return errors.New("save receipt failed")
			}
			var created bool
			deliveryID, created, err = mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
				DeliveryKey: "booking:" + bookingID.String(), SourceKind: "booking", SourceID: bookingID.String(),
				TemplateName: "booking_confirmed", TemplateVersion: 1, SendBy: time.Now().UTC().Add(time.Hour),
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
		assertPostconditionMutations(t, ctx, admin, opts, []postconditionMutation{
			{"worker_extra_insert_status", "GRANT INSERT (status) ON app.mail_deliveries TO clinic_worker", "REVOKE INSERT (status) ON app.mail_deliveries FROM clinic_worker"},
		})
	})

	t.Run("worker_only_custom_owner", func(t *testing.T) {
		opts := preparePortable(t, c, "mailer", "worker", true,
			"SELECT to_regclass('app.mail_deliveries') IS NOT NULL AND to_regclass('app.mail_delivery_recovery') IS NOT NULL;\n",
			map[string]string{
				"00001_river.sql":           riverSQL,
				"00002_mail_deliveries.sql": mailDeliveriesSQL,
				"00003_mail_recovery.sql":   mailRecoverySQL,
			})
		admin := connect(t, c.AdminDSN("mailer"))
		sql(t, admin, "CREATE ROLE mailer_app LOGIN")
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

		assertPostconditionMutations(t, ctx, admin, opts, []postconditionMutation{
			{"worker_extra_insert_status", "GRANT INSERT (status) ON app.mail_deliveries TO mailer_worker", "REVOKE INSERT (status) ON app.mail_deliveries FROM mailer_worker"},
			{"rogue_app_select", "GRANT SELECT ON app.mail_deliveries TO mailer_app", "REVOKE SELECT ON app.mail_deliveries FROM mailer_app"},
		})
	})

	for _, tc := range []struct {
		name, owner, roles string
		withRiver          bool
		files              map[string]string
		revokeAfter        string
	}{
		{
			name: "missing_deliveries_table_when_recovery_present_rejected", owner: "reconly", roles: "worker", withRiver: true,
			files: map[string]string{
				"00001_river.sql":         riverSQL,
				"00002_recovery_only.sql": "-- +goose Up\nCREATE TABLE app.mail_delivery_recovery (decision_id uuid PRIMARY KEY);\nGRANT SELECT, INSERT ON app.mail_delivery_recovery TO reconly_worker;\n",
			},
		},
		{
			name: "missing_recovery_table_rejected", owner: "mailonly", roles: "worker", withRiver: true,
			files: map[string]string{"00001_river.sql": riverSQL, "00002_mail_deliveries.sql": mailDeliveriesSQL},
		},
		{
			name: "generated_mail_column_rejected", owner: "genmail", roles: "worker", withRiver: true,
			files: map[string]string{
				"00001_river.sql": riverSQL,
				"00002_mail_deliveries.sql": strings.Replace(mailDeliveriesSQL,
					"status text NOT NULL DEFAULT 'pending'",
					"status text NOT NULL GENERATED ALWAYS AS ('pending'::text) STORED", 1),
				"00003_mail_recovery.sql": mailRecoverySQL,
			},
		},
		{
			name: "mail_deliveries_without_river_rejected", owner: "norivdel", roles: "worker",
			files: map[string]string{"00001_mail.sql": mailDeliveriesSQL},
		},
		{
			name: "mail_recovery_without_river_rejected", owner: "norivrec", roles: "worker",
			files: map[string]string{"00001_mail.sql": "-- +goose Up\nCREATE TABLE app.mail_delivery_recovery (decision_id uuid PRIMARY KEY);\n"},
		},
		{
			name: "generated_receipt_column_rejected", owner: "genrec", roles: "app",
			files: map[string]string{
				"00001_receipt.sql": strings.Replace(receiptSQL,
					"comparison_version bigint NOT NULL CHECK (comparison_version > 0)",
					"comparison_version bigint NOT NULL GENERATED ALWAYS AS (1) STORED CHECK (comparison_version > 0)", 1),
			},
		},
		{
			name: "receipt_worker_only_rejected", owner: "recwork", roles: "worker",
			files:       map[string]string{"00001_receipt.sql": strings.Replace(receiptSQL, "'_app'", "'_worker'", 1)},
			revokeAfter: "REVOKE SELECT, INSERT ON app.request_receipt FROM recwork_worker",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := preparePortable(t, c, tc.owner, tc.roles, tc.withRiver, "SELECT true;\n", tc.files)
			if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
				t.Fatalf("%s: got err=%v, want ErrPostconditions", tc.name, err)
			}
			if tc.revokeAfter != "" {
				sql(t, connect(t, c.AdminDSN(tc.owner)), tc.revokeAfter)
				if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
					t.Fatalf("%s after revoke: got err=%v, want ErrPostconditions", tc.name, err)
				}
			}
		})
	}

	t.Run("idempotency_schema_rejects_cluster_global_app_without_usage", func(t *testing.T) {
		opts := preparePortable(t, c, "recstray", "worker", false,
			"SELECT to_regclass('app.request_receipt') IS NOT NULL;\n",
			map[string]string{"00001_receipt.sql": receiptSQL})
		admin := connect(t, c.AdminDSN("recstray"))
		sql(t, admin, "CREATE ROLE recstray_app NOLOGIN")
		if _, err := migrate.Run(ctx, opts); err == nil || errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("receipt schema without app USAGE: got err=%v, want DDL failure before postconditions", err)
		}
		assertSQL(t, ctx, admin, `SELECT to_regclass('app.request_receipt') IS NULL`)
	})

	t.Run("receipt_independent_postconditions", func(t *testing.T) {
		opts := preparePortable(t, c, "recchk", "app,worker", false,
			"SELECT to_regclass('app.request_receipt') IS NOT NULL;\n",
			map[string]string{"00001_receipt.sql": receiptSQL})
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 1 {
			t.Fatalf("applied=%d, want 1", applied)
		}
		admin := connect(t, c.AdminDSN("recchk"))
		assertPostconditionMutations(t, ctx, admin, opts, []postconditionMutation{
			{"worker_select", "GRANT SELECT ON app.request_receipt TO recchk_worker", "REVOKE SELECT ON app.request_receipt FROM recchk_worker"},
			{"missing_insert", "REVOKE INSERT ON app.request_receipt FROM recchk_app", "GRANT INSERT ON app.request_receipt TO recchk_app"},
			{"weakened_pk", "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, idempotency_key)", "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)"},
			{"exclude_key_across_scopes", "ALTER TABLE app.request_receipt ADD CONSTRAINT global_key EXCLUDE USING btree (idempotency_key WITH =)", "ALTER TABLE app.request_receipt DROP CONSTRAINT global_key"},
			{"extra_not_null_column_without_default", "ALTER TABLE app.request_receipt ADD COLUMN extra text NOT NULL", "ALTER TABLE app.request_receipt DROP COLUMN extra"},
		})
	})

	t.Run("receipt_strict_status_allowed_and_missing_check_rejected", func(t *testing.T) {
		strictReceipt := strings.Replace(receiptSQL, "CHECK (http_status BETWEEN 200 AND 299)", "CHECK (http_status = 201)", 1)
		opts := preparePortable(t, c, "receipts", "app", false,
			"SELECT to_regclass('app.request_receipt') IS NOT NULL;\n",
			map[string]string{"00001_receipt.sql": strictReceipt})
		applied, err := migrate.Run(ctx, opts)
		check(t, err)
		if applied != 1 {
			t.Fatalf("applied=%d, want 1", applied)
		}
		admin := connect(t, c.AdminDSN("receipts"))
		assertPostconditionMutations(t, ctx, admin, opts, []postconditionMutation{
			{"dropped_http_status_check", "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_http_status_check", "ALTER TABLE app.request_receipt ADD CONSTRAINT request_receipt_http_status_check CHECK (http_status = 201)"},
		})
	})
}
