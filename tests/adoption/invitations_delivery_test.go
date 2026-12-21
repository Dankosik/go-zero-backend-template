//go:build integration

package adoption_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationObligations(t *testing.T) {
	for _, profile := range []string{"jobs", "events"} {
		t.Run(profile, func(t *testing.T) {
			i := adoptInvitations(t, profile)
			i.psql(t, "invitations", `BEGIN;
				CREATE ROLE invitations_worker LOGIN;
				GRANT USAGE ON SCHEMA app TO invitations_worker;
				ALTER ROLE invitations_worker IN DATABASE invitations SET search_path = app, pg_temp;
				COMMIT;`)
			i.migrate(t, "invitations", "applied=3")
			for _, checkFile := range []string{"verify.sql", profile + "/verify.sql"} {
				path := i.checkout + "/" + productService + "/" + checkFile
				original := read(t, path)
				write(t, path, []byte("SELECT false;"))
				i.migrate(t, "invitations", "migration_postconditions")
				write(t, path, original)
			}
			i.migrate(t, "invitations", "applied=0")
			i.psql(t, "invitations", "GRANT CONNECT ON DATABASE invitations TO invitations_app")
			i.seedInvitations(t)

			i.psql(t, "invitations", "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_app")
			refused := i.serveInvitations(t, invitationDB)
			expectExit(t, refused, 1)
			if !strings.Contains(i.output(t, refused), "phase=startup outcome=failed cause=postgres_target") {
				t.Fatal("expected a startup refusal without enqueue privileges")
			}
			i.psql(t, "invitations", "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app")
			app := i.serveInvitations(t, invitationDB)
			i.probe(t, "TestInvitationEnqueueFailure")
			stop(t, app)
			logs := i.relayFault(t, "TestInvitationsCommitLoss")
			invitationDiagnostic(t, logs, "commit", "outcome_unknown", "deadline")
			before := i.obligation(t, profile)
			replacement := i.serveInvitations(t, invitationDB)
			i.probe(t, "TestInvitationRecovery")
			if i.obligation(t, profile) != before {
				t.Fatal("authorized replay replaced the accepted decision or its obligation")
			}
			stop(t, replacement)
			if profile == "jobs" {
				i.runDispatch(t)
			}
			check(t, probe.StopPostgres(i.pg))
		})
	}
}

func (i *invitations) runDispatch(t *testing.T) {
	t.Helper()
	i.compile(t, i.checkout, i.scratch+"/worker", "build", "./"+productService+"/jobs/cmd/worker")
	config := i.scratch + "/invitations_worker"
	password := probe.Password()
	write(t, config+"/password", password)
	write(t, config+"/ca.crt", read(t, i.scratch+"/probe/ca.crt"))
	write(t, config+"/worker.yaml", read(t, i.checkout+"/"+productService+"/jobs/cmd/worker/worker.yaml"))
	i.psql(t, "invitations", fmt.Sprintf(`ALTER ROLE invitations_worker PASSWORD '%s';
		GRANT CONNECT ON DATABASE invitations TO invitations_worker;`, password))
	id := i.start(t, "65532:65532", "/worker", []string{
		"--mount", bind(i.scratch+"/worker", "/worker"),
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(config, "/config"),
	}, i.runtime, "-f", "/config/worker.yaml")
	deadline := time.Now().Add(20 * time.Second)
	for i.psql(t, "invitations", `SELECT count(*) FROM app.invitation_dispatch d
		JOIN app.river_job j ON j.args->>'invitation_id'=d.invitation_id::text
		WHERE d.prepared_at IS NOT NULL AND d.cancelled_at IS NULL AND j.state='completed'`) != "1" {
		if time.Now().After(deadline) || docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
			t.Fatal("worker did not complete the dispatch")
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop(t, id)
	if i.psql(t, "postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename='invitations_worker'") != "0" {
		t.Fatal("worker kept a session after shutdown")
	}
}

func (i *invitations) obligation(t *testing.T, profile string) string {
	t.Helper()
	query := `SELECT i.id, r.accepted_at, j.id, j.args FROM app.invitations i
		JOIN app.request_receipt r ON r.response->>'id'=i.id::text AND r.tenant_id=i.team_id
			AND r.principal_id=i.created_by AND r.operation='invitations.create' AND r.http_status=201
		CROSS JOIN app.river_job j
		WHERE (SELECT count(*) FROM app.invitations)=1 AND (SELECT count(*) FROM app.request_receipt)=1
			AND (SELECT count(*) FROM app.river_job)=1 AND j.state='available' AND j.attempt=0`
	if profile == "jobs" {
		query += ` AND j.kind='invitation_dispatch_v1' AND j.args->>'invitation_id'=i.id::text
			AND (SELECT count(*)=1 AND bool_and(invitation_id=i.id AND prepared_at IS NULL)
				FROM app.invitation_dispatch)`
	} else {
		query += ` AND j.kind='publish_event_v1' AND j.args->>'destination'='INVITATIONS'
			AND j.args->>'subject'='invitations.created.v1'
			AND j.args#>>'{immutable_attributes,ce-subject,0}'=i.id::text
			AND (SELECT count(*)=1 AND bool_and(job_id=j.id AND event_id::text=j.args->>'event_id')
				FROM app.outbox_publication)`
	}
	snapshot := i.psql(t, "invitations", query)
	if snapshot == "" {
		t.Fatal("expected one invitation, one matching receipt and one pending obligation")
	}
	return snapshot
}
