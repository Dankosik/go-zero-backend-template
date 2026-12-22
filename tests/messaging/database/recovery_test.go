//go:build integration

package database_test

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

func TestRecoveryConstraints(t *testing.T) {
	c := pgtest.Start(t)
	for _, owner := range []string{"audit", "projection"} {
		t.Run(owner, func(t *testing.T) {
			c.Provision(t, fixture+"/"+owner, owner, "worker")
			db := connect(t, c.DSN(owner+"_worker"))
			sql(t, db, `INSERT INTO app.inbox_quarantine
				(logical_consumer,stream,stream_generation,stream_sequence,subject,original_headers,
				original_payload,payload_sha256,failure_class,failure_code)
				VALUES ('consumer','ORDERS','g1',1,'orders.drafted.v1','','',repeat('0',64),'unresolved','missing')`)
			t.Run("case_state", func(t *testing.T) {
				_, err := db.Exec(t.Context(), "UPDATE app.inbox_quarantine SET resolution_state='invalid', redrive_id=gen_random_uuid()")
				if state(err) != "23514" {
					t.Errorf("unknown state with an attempt returned SQLSTATE %q", state(err))
				}
				for _, value := range []string{"redrive_requested", "outcome_unknown", "resolved_redriven"} {
					_, err := db.Exec(t.Context(), "UPDATE app.inbox_quarantine SET resolution_state=$1, redrive_id=NULL", value)
					if state(err) != "23514" {
						t.Errorf("state %q without attempt returned SQLSTATE %q", value, state(err))
					}
				}
			})
			t.Run("active_attempt", func(t *testing.T) {
				const admit = `INSERT INTO app.inbox_recovery
					(decision_id,quarantine_id,action,actor,reason,dependents,budget,attempt_id,result)
					SELECT id,quarantine_id,'redrive','owner','reviewed','',2,id,'started'
					FROM app.inbox_quarantine CROSS JOIN (SELECT gen_random_uuid() AS id) AS attempt`
				sql(t, db, admit)
				for _, result := range []string{"started", "outcome_unknown"} {
					if result == "outcome_unknown" {
						sql(t, db, "UPDATE app.inbox_recovery SET result='outcome_unknown'")
					}
					if _, err := db.Exec(t.Context(), admit); state(err) != "23505" {
						t.Errorf("second attempt during %s returned SQLSTATE %q", result, state(err))
					}
				}
				sql(t, db, "UPDATE app.inbox_recovery SET result='rolled_back', finished_at=now()")
				sql(t, db, admit)
				assert(t, db, "SELECT count(*)=2 AND count(finished_at)=1 FROM app.inbox_recovery")
			})
			if owner == "audit" {
				t.Run("audit_values", func(t *testing.T) { checkAuditValues(t, db) })
			}
		})
	}
}

func checkAuditValues(t *testing.T, db *pgx.Conn) {
	const add = `WITH receipt AS (
		INSERT INTO app.inbox (logical_consumer,event_id,subject,ce_source,ce_type,ce_subject,ce_time_raw,
			ce_dataschema,ce_entityrevision,ce_causationid,payload_sha256,stream,stream_generation,stream_sequence)
		VALUES ('consumer',gen_random_uuid(),'orders.drafted.v1','/orders','draft','draft','2026-01-01T00:00:00.000000Z',
			'urn:orders',1,'',repeat('0',64),'ORDERS','g1',1)
		RETURNING logical_consumer,event_id)
		INSERT INTO app.audit_entry (logical_consumer,event_id,draft_id,product_id,quantity,amount_minor,currency,offer_revision)
		SELECT logical_consumer,event_id,gen_random_uuid(),gen_random_uuid(),$1,$2,$3,$4 FROM receipt`
	for _, values := range [][]any{
		{0, 1, "USD", 1},
		{int64(2147483648), 1, "USD", 1},
		{1, -1, "USD", 1},
		{1, 1, "EUR", 1},
		{1, 1, "USD", 0},
	} {
		if _, err := db.Exec(t.Context(), add, values...); state(err) != "23514" {
			t.Errorf("invalid audit values %v returned SQLSTATE %q", values, state(err))
		}
	}
	_, err := db.Exec(t.Context(), add, 2147483647, 0, "USD", 1)
	check(t, err)
	assert(t, db, "SELECT count(*)=1 AND (SELECT count(*)=1 FROM app.inbox) FROM app.audit_entry")
}
