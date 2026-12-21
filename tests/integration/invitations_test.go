//go:build data

package integration_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/probe"
)

type invitations struct {
	*lab
	release delivery
}

const invitationDB = "postgres.test:5432"

func TestInvitations(t *testing.T) {
	l := newLab(t)
	i := &invitations{lab: l, release: l.invitationRelease(t, nil)}
	i.prepareInvitations(t)
	if !t.Run("schema", i.schema) || !t.Run("startup", i.startup) {
		return
	}
	if !t.Run("create", i.createInvitation) || !t.Run("restart", i.restart) {
		return
	}
	t.Run("database", i.database)
	t.Run("faults", i.faults)
	check(t, probe.StopPostgres(l.pg))
}

func (i *invitations) database(t *testing.T) {
	for _, file := range []string{"server.crt", "server.key"} {
		write(t, i.scratch+"/probe/"+file, read(t, i.scratch+"/invitations_app/"+file))
	}
	for _, tc := range []struct{ name, dir, service string }{
		{"TestRunClosesPoolOnBindFailure", i.root, "tests/adoption/invitations"},
		{"TestInvitationsDatabase", i.checkout, productService},
	} {
		bin := i.scratch + "/" + tc.name
		i.compile(t, tc.dir, bin, "test", "-c", "-tags=data", "./"+tc.service+"/internal/app")
		id := i.start(t, "65532:65532", "/case", []string{"--mount", bind(bin, "/case"),
			"--mount", bind(i.scratch+"/probe", "/run/probe")}, i.runtime, "-test.v", "-test.timeout=30s", "-test.run=^"+tc.name+"$")
		result(t, id, tc.name)
	}
}

func (i *invitations) prepareInvitations(t *testing.T) {
	t.Helper()
	i.compile(t, i.root, i.scratch+"/case", "test", "-c", "-tags=data", "./tests/integration/probe")
	i.secrets(t, "invitations", composition{Postgres: true})
	write(t, i.scratch+"/hosts", []byte("127.0.0.1 postgres.test wrong.test\n"))
	write(t, i.scratch+"/probe/api.crt", probe.IssueTLS(t, i.scratch, "invitations_app"))
	write(t, i.scratch+"/invitations_app/ca.crt", read(t, i.scratch+"/probe/ca.crt"))
	i.config = string(read(t, i.checkout+"/"+productService+"/cmd/api/invitations.yaml"))
	t.Logf("settings=sha256:%x", sha256.Sum256([]byte(i.config)))
	i.startPostgres(t, "invitations")
	i.issuer(t)
}

const invitationIssuer = "https://127.0.0.1:9443/realms/test"

func (i *invitations) issuer(t *testing.T) {
	t.Helper()
	provider := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	keys := httptest.NewRecorder()
	provider.ServeHTTP(keys, httptest.NewRequest("GET", provider.Issuer+"/protocol/openid-connect/certs", nil))
	if keys.Code != 200 {
		t.Fatal("test issuer did not publish its keys")
	}
	write(t, i.scratch+"/invitations_app/issuer.crt", probe.IssueTLS(t, i.scratch, "issuer"))
	write(t, i.scratch+"/issuer/keys", keys.Body.Bytes())
	token := provider.SignAccess(t, map[string]any{"iss": invitationIssuer, "exp": time.Now().Add(time.Hour).Unix()})
	write(t, i.scratch+"/probe/token", []byte(token))
	id := i.start(t, "65532:65532", "/case", []string{"--mount", bind(i.scratch+"/case", "/case"),
		"--mount", bind(i.scratch+"/issuer", "/issuer")}, i.runtime, "-test.v", "-test.timeout=15m", "-test.run=^TestInvitationIssuer$")
	waitLog(t, id, "issuer ready")
}

func (i *invitations) seedInvitations(t *testing.T) {
	t.Helper()
	i.psql(t, "invitations", fmt.Sprintf(`INSERT INTO app.invitation_accounts (issuer, subject, account_id)
		VALUES ('%s','employee','20000000-0000-4000-8000-000000000001');
		INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ('10000000-0000-4000-8000-000000000001','20000000-0000-4000-8000-000000000001',true,true,true)`, invitationIssuer))
}

func (i *invitations) migration(t *testing.T, release bool, want string) {
	t.Helper()
	d := i.release
	opts := []string{"--platform", "linux/amd64", "--workdir", "/release",
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(i.scratch+"/invitations_migrator", "/run/migration"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=" + invitationDB}
	args := []string{"invitations"}
	if release {
		opts = append(opts, "--mount", bind(d.path, "/release"))
		args = append(args, "--release", d.revision, d.image, d.hash)
	} else {
		opts = append(opts, "--mount", bind(d.path+"/migrate", "/release/migrate"),
			"--mount", bind(d.path+"/services", "/release/services"))
	}
	id := i.start(t, "65532:65532", "/release/migrate", opts, d.runtime, args...)
	code := 1
	if strings.HasPrefix(want, "applied=") {
		code = 0
	}
	if got := expectExit(t, id, code); got != want {
		if !migrationOutcome.MatchString(got) {
			t.Fatal("unexpected migration diagnostic")
		}
		t.Fatalf("migration: expected %s, got %s", want, got)
	}
}

func (i *invitations) serveInvitations(t *testing.T, address string) string {
	t.Helper()
	config := strings.Replace(i.config, invitationDB, address, 1)
	write(t, i.scratch+"/invitations_app/service.yaml", []byte(config))
	return i.start(t, "65532:65532", "/app", []string{
		"--pid", "container:" + i.network,
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(i.scratch+"/invitations_app", "/config"),
	}, i.app, "-f", "/config/service.yaml")
}

func (i *invitations) output(t *testing.T, id string) string {
	t.Helper()
	logs, err := exec.CommandContext(t.Context(), "docker", "logs", id).CombinedOutput()
	check(t, err)
	for _, marker := range []string{probe.Marker, "@example.test", "/config/", "postgres.test", "PRIVATE KEY",
		"30000000-0000-4000-8000-00000000000", string(read(t, i.scratch+"/probe/token"))} {
		if bytes.Contains(logs, []byte(marker)) {
			t.Fatal("sensitive Invitations process output")
		}
	}
	return string(logs)
}

func (i *invitations) startup(t *testing.T) {
	fail := func(address string) {
		t.Helper()
		id := i.serveInvitations(t, address)
		expectExit(t, id, 1)
		if !strings.Contains(i.output(t, id), "phase=startup outcome=failed") {
			t.Fatal("missing startup failure")
		}
		if i.psql(t, "postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename='invitations_app'") != "0" {
			t.Fatal("failed startup kept a session")
		}
	}
	settings := i.config
	i.config = strings.Replace(settings, "  CAFile: /config/ca.crt", "", 1)
	fail(invitationDB)
	i.config = settings
	fail("wrong.test:5432")
	i.psql(t, "postgres", "ALTER DATABASE invitations RENAME TO offline")
	fail(invitationDB)
	i.psql(t, "postgres", "ALTER DATABASE offline RENAME TO invitations")
	i.psql(t, "invitations", "ALTER TABLE app.invitations RENAME TO hidden")
	fail(invitationDB)
	if i.psql(t, "invitations", "SELECT to_regclass('app.invitations') IS NULL") != "t" {
		t.Fatal("API created a missing table")
	}
	i.psql(t, "invitations", "ALTER TABLE app.hidden RENAME TO invitations; ALTER TABLE app.invitations ALTER COLUMN email TYPE varchar")
	fail(invitationDB)
	i.psql(t, "invitations", `ALTER TABLE app.invitations ALTER COLUMN email TYPE text;
		ALTER TABLE app.request_receipt RENAME COLUMN idempotency_key TO saved_key;
		ALTER TABLE app.request_receipt ADD COLUMN idempotency_key text NOT NULL`)
	fail(invitationDB)
	i.psql(t, "invitations", `ALTER TABLE app.request_receipt DROP COLUMN idempotency_key;
		ALTER TABLE app.request_receipt RENAME COLUMN saved_key TO idempotency_key;
		REVOKE INSERT(created_by) ON app.invitations FROM invitations_app`)
	fail(invitationDB)
	i.psql(t, "invitations", "GRANT INSERT(created_by) ON app.invitations TO invitations_app")
	i.migration(t, true, "applied=0")
}

func (i *invitations) createInvitation(t *testing.T) {
	id := i.serveInvitations(t, invitationDB)
	i.probe(t, "TestInvitationCreate")
	saved := i.psql(t, "invitations", "SELECT id FROM app.invitations")
	write(t, i.scratch+"/probe/id", []byte(saved))
	session := i.psql(t, "invitations", "SELECT pid FROM pg_stat_activity WHERE usename='invitations_app'")
	other := i.serveInvitations(t, invitationDB)
	expectExit(t, other, 1)
	if !strings.Contains(i.output(t, other), "listen_failed") || session == "" ||
		i.psql(t, "invitations", "SELECT pid FROM pg_stat_activity WHERE usename='invitations_app'") != session {
		t.Fatal("late listener failure left unexpected application sessions")
	}
	i.probe(t, "TestInvitationDenied")
	i.probe(t, "TestInvitationScope")
	i.probe(t, "TestInvitationRead")
	stop(t, id)
	i.output(t, id)
}

func (i *invitations) restart(t *testing.T) {
	id := i.serveInvitations(t, invitationDB)
	i.probe(t, "TestInvitationRead")
	state := instance(t, id)
	i.probe(t, "TestInvitationGrants")
	check(t, probe.StopPostgres(i.pg))
	i.probe(t, "TestInvitationOffline")
	docker(t, "start", i.pg)
	probe.WaitPostgres(t, i.pg)
	i.probe(t, "TestInvitationRestored")
	if instance(t, id) != state {
		t.Fatal("API restarted during grant or database recovery")
	}
	stop(t, id)
	logs := i.output(t, id)
	invitationDiagnostic(t, logs, "write", "unavailable", "42501")
	invitationDiagnostic(t, logs, "read", "unavailable", "42501")
}
