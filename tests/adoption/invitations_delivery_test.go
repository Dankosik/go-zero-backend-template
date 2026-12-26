//go:build integration

package adoption_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationObligations(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"jobs", "events"} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			i := adoptInvitations(t, profile)
			i.psql(t, "invitations", `BEGIN;
				CREATE ROLE invitations_worker LOGIN;
				GRANT USAGE ON SCHEMA app TO invitations_worker;
				ALTER ROLE invitations_worker IN DATABASE invitations SET search_path = app, pg_temp;
				COMMIT;`)
			applied := "applied=5"
			extensionRevoke, extensionGrant := "REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker", "GRANT SELECT ON app.invitation_mail_source TO invitations_worker"
			if profile == "events" {
				applied = "applied=3"
				extensionRevoke, extensionGrant = "REVOKE SELECT ON app.river_queue FROM invitations_worker", "GRANT SELECT ON app.river_queue TO invitations_worker"
			}
			i.migrate(t, "invitations", applied)
			for _, change := range []struct{ revoke, grant string }{
				{"REVOKE SELECT ON app.invitation_accounts FROM invitations_app", "GRANT SELECT ON app.invitation_accounts TO invitations_app"},
				{extensionRevoke, extensionGrant},
			} {
				i.psql(t, "invitations", change.revoke+";")
				i.migrate(t, "invitations", "migration_postconditions")
				i.psql(t, "invitations", change.grant+";")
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
			if profile == "jobs" {
				i.runDispatch(t)
			}
			stop(t, replacement)
			check(t, probe.StopPostgres(i.pg))
		})
	}
}

func (i *invitations) runDispatch(t *testing.T) {
	t.Helper()
	i.compile(t, i.checkout, i.scratch+"/worker", "build", "./"+productService+"/jobs/cmd/worker")
	adoptiontest.Binary(t, i.scratch+"/worker").Reject(t, "github.com/nats-io/", "github.com/pressly/goose/v3", "golang.org/x/oauth2")
	config := i.scratch + "/invitations_worker"
	password := probe.Password()
	mailKey := probe.Password()
	write(t, config+"/password", password)
	write(t, config+"/ca.crt", read(t, i.scratch+"/probe/ca.crt"))
	write(t, config+"/mail.crt", probe.IssueTLS(t, i.scratch, "mail"))
	write(t, i.scratch+"/mail/api_key", mailKey)
	write(t, config+"/mail_api_key", mailKey)
	write(t, config+"/worker.yaml", read(t, i.checkout+"/"+productService+"/jobs/cmd/worker/worker.yaml"))
	mailSrv := i.start(t, "65532:65532", "/case", []string{
		"--mount", bind(i.scratch+"/case", "/case"),
		"--mount", bind(i.scratch+"/mail", "/mail"),
	}, i.runtime, "-test.v", "-test.timeout=15m", "-test.run=^TestInvitationMailProvider$")
	waitLog(t, mailSrv, "mail ready")
	i.psql(t, "invitations", fmt.Sprintf(`ALTER ROLE invitations_worker PASSWORD '%s';
		GRANT CONNECT ON DATABASE invitations TO invitations_worker;`, password))
	id := i.start(t, "65532:65532", "/worker", []string{
		"--mount", bind(i.scratch+"/worker", "/worker"),
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(config, "/config"),
	}, i.runtime, "-f", "/config/worker.yaml")
	i.waitSent(t, id, "1")
	i.probe(t, "TestInvitationResend")
	i.waitSent(t, id, "2")
	stop(t, id)
	i.output(t, id)
	if i.psql(t, "postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename='invitations_worker'") != "0" {
		t.Fatal("worker kept a session after shutdown")
	}
}

func (i *invitations) waitSent(t *testing.T, id, want string) {
	t.Helper()
	pollCtx, pollCancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer pollCancel()
	pending := errors.New("delivery not yet completed")
	_, err := backoff.Retry(pollCtx, func() (struct{}, error) {
		if i.psql(t, "invitations", `SELECT count(*) FROM app.mail_deliveries d
			JOIN app.river_job j ON j.id=d.river_job_id AND j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.status='sent' AND d.provider_name='resend' AND d.provider_message_id='adopt-'||d.delivery_id::text
				AND d.finalized_at IS NOT NULL AND j.state='completed'`) == want {
			return struct{}{}, nil
		}
		if docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
			return struct{}{}, backoff.Permanent(errors.New("worker stopped before completing mail delivery"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("expected %s completed mail deliveries: %v", want, err)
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
		query += ` AND j.kind='mail_send_v1' AND j.queue='mail'
			AND (SELECT count(*)=1 AND bool_and(source_kind='invitation' AND source_id=i.id
				AND delivery_key='invitation:'||i.id::text AND template_name='invitation'
				AND template_version=1 AND status='pending' AND j.args->>'delivery_id'=delivery_id::text)
				FROM app.mail_deliveries)`
	} else {
		query += ` AND j.kind='publish_event_v1' AND j.args->>'destination'='INVITATIONS'
			AND j.args->>'subject'='invitations.created.v1'
			AND j.args#>>'{immutable_attributes,ce-subject,0}'=i.id::text`
	}
	snapshot := i.psql(t, "invitations", query)
	if snapshot == "" {
		t.Fatal("expected one invitation, one matching receipt and one pending obligation")
	}
	return snapshot
}
