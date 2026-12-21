//go:build data

package integration_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/probe"
)

func (l *lab) addObligation(t *testing.T, profile string) {
	t.Helper()
	const examples = "tests/adoption/invitations/testdata/"
	product := l.checkout + "/" + productService
	input := l.root + "/" + examples
	l.copyInvitationFiles(t, "dev/migrate/river.go", "internal/platform/jobs/enqueue/*.go")
	if profile == "jobs" {
		l.copyInvitationFiles(t, examples+"jobs/enqueue.go")
	} else {
		l.copyInvitationFiles(t, "internal/platform/event/*.go", "internal/platform/outbox/*.go",
			examples+"events/writer.go", examples+"events/contract/created.go",
			examples+"events/internal/gen/events/invitations/v1/*.pb.go")
	}
	write(t, product+"/postgres.json", read(t, input+"postgres.json"))
	write(t, product+"/migrations/00003_river.sql", read(t, input+profile+"/00003_river.sql"))
	query := func(path string) string {
		return strings.TrimSuffix(strings.TrimSpace(string(read(t, path+"/verify.sql"))), ";")
	}
	write(t, product+"/verify.sql", []byte("SELECT ("+query(product)+") AND ("+query(input+profile)+");\n"))

	main := product + "/cmd/api/main.go"
	source := string(read(t, main))
	const start = "return app.Run(startup, c, nil)"
	if strings.Count(source, start) != 1 || strings.Count(source, "import (") != 1 {
		t.Fatal("expected the base Invitations command")
	}
	source = strings.Replace(source, "import (", "import (\n\t\"example.org/team/services/invitations/internal/"+profile+"\"", 1)
	source = strings.Replace(source, start, `enqueue, err := `+profile+`.New()
	if err != nil {
		return err
	}
	return app.Run(startup, c, &app.Delivery{Enqueue: enqueue, AccessSQL: `+profile+`.AccessSQL})`, 1)
	write(t, main, []byte(source))
}

func TestInvitationObligations(t *testing.T) {
	for _, profile := range []string{"jobs", "events"} {
		t.Run(profile, func(t *testing.T) {
			l := newLab(t)
			release := l.invitationRelease(t, func() { l.addObligation(t, profile) })
			i := &invitations{lab: l, release: release}
			i.prepareInvitations(t)
			i.psql(t, "invitations", `BEGIN;
				CREATE ROLE invitations_worker LOGIN;
				GRANT USAGE ON SCHEMA app TO invitations_worker;
				ALTER ROLE invitations_worker IN DATABASE invitations SET search_path = app, pg_temp;
				COMMIT;`)
			i.migration(t, true, "applied=3")
			i.migration(t, true, "applied=0")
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
			check(t, probe.StopPostgres(i.pg))
		})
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
