//go:build integration

package adoption_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"go.yaml.in/yaml/v2"

	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

type invitationsPostgresYAML struct {
	Address      string `yaml:"Address"`
	Database     string `yaml:"Database"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile,omitempty"`
	MaxConns     int32  `yaml:"MaxConns"`
}

type invitationsTelemetryYAML struct {
	Enabled          bool    `yaml:"Enabled"`
	Endpoint         string  `yaml:"Endpoint"`
	CAFile           string  `yaml:"CAFile"`
	SampleRatio      float64 `yaml:"SampleRatio"`
	ExportIntervalMs int64   `yaml:"ExportIntervalMs"`
}

type invitationsYAMLConfig struct {
	ListenOn           string                    `yaml:"ListenOn"`
	TimeoutMillis      int64                     `yaml:"TimeoutMillis"`
	ShutdownWaitMillis int64                     `yaml:"ShutdownWaitMillis"`
	MaxBytes           int64                     `yaml:"MaxBytes"`
	MaxConcurrent      int                       `yaml:"MaxConcurrent"`
	TLS                bookingTLSConfig          `yaml:"TLS"`
	TeamID             string                    `yaml:"TeamID"`
	Identity           bookingIdentityConfig     `yaml:"Identity"`
	Postgres           invitationsPostgresYAML   `yaml:"Postgres"`
	Telemetry          *invitationsTelemetryYAML `yaml:"Telemetry,omitempty"`
}

func parseInvitationsConfig(t *testing.T, raw string) invitationsYAMLConfig {
	t.Helper()
	var cfg invitationsYAMLConfig
	check(t, yaml.UnmarshalStrict([]byte(raw), &cfg))
	return cfg
}

func marshalInvitationsConfig(t *testing.T, cfg invitationsYAMLConfig) []byte {
	t.Helper()
	raw, err := yaml.Marshal(cfg)
	check(t, err)
	return raw
}

type invitations struct {
	*lab
	provider *identitytest.Provider
}

const invitationDB = "postgres.test:5432"

func TestInvitations(t *testing.T) {
	i := adoptInvitations(t, "")
	if !t.Run("schema", i.schema) || !t.Run("startup", i.startup) {
		return
	}
	t.Run("https", func(t *testing.T) {
		id := i.serveInvitations(t, invitationDB)
		i.probe(t, "TestInvitationTLS")
		stop(t, id)
		logs := i.output(t, id)
		if !strings.Contains(logs, "http request") || !strings.Contains(logs, "http_transport_error") {
			t.Fatal("expected request and transport failure diagnostics")
		}
	})
	if !t.Run("create", i.createInvitation) || !t.Run("restart", i.restart) {
		return
	}
	t.Run("faults", i.faults)
	check(t, probe.StopPostgres(i.pg))
}

func (i *invitations) prepareInvitations(t *testing.T) {
	t.Helper()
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
	i.provider = provider
	keys := httptest.NewRecorder()
	provider.ServeHTTP(keys, httptest.NewRequest(http.MethodGet, provider.Issuer+"/protocol/openid-connect/certs", http.NoBody))
	if keys.Code != 200 {
		t.Fatal("test issuer did not publish its keys")
	}
	write(t, i.scratch+"/invitations_app/issuer.crt", probe.IssueTLS(t, i.scratch, "issuer"))
	write(t, i.scratch+"/issuer/keys", keys.Body.Bytes())
	token := provider.SignAccess(t, map[string]any{"iss": invitationIssuer, "exp": time.Now().Add(time.Hour).Unix()})
	write(t, i.scratch+"/probe/token", []byte(token))
	id := i.start(t, "65532:65532", "/case", []string{
		"--mount", bind(i.scratch+"/case", "/case"),
		"--mount", bind(i.scratch+"/issuer", "/issuer"),
	}, i.runtime, "-test.v", "-test.timeout=15m", "-test.run=^TestInvitationIssuer$")
	waitLog(t, id, "issuer ready")
}

func (i *invitations) seedInvitations(t *testing.T) {
	t.Helper()
	i.psql(t, "invitations", fmt.Sprintf(`INSERT INTO app.invitation_accounts (issuer, subject, account_id)
		VALUES ('%s','employee','20000000-0000-4000-8000-000000000001');
		INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ('10000000-0000-4000-8000-000000000001','20000000-0000-4000-8000-000000000001',true,true,true)`, invitationIssuer))
}

func (i *invitations) serveInvitations(t *testing.T, address string) string {
	t.Helper()
	cfg := parseInvitationsConfig(t, i.config)
	cfg.Postgres.Address = address
	write(t, i.scratch+"/invitations_app/service.yaml", marshalInvitationsConfig(t, cfg))
	return i.start(t, "65532:65532", "/app", []string{
		"--pid", "container:" + i.network,
		"--mount", bind(i.scratch+"/api", "/app"),
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(i.scratch+"/invitations_app", "/config"),
	}, i.runtime, "-f", "/config/service.yaml")
}

func (i *invitations) output(t *testing.T, id string) string {
	t.Helper()
	logs, err := exec.CommandContext(t.Context(), "docker", "logs", id).CombinedOutput()
	check(t, err)
	if regexp.MustCompile(`\b(\d+\.){3}\d+\b`).Match(logs) {
		t.Fatal("raw address in application output")
	}
	markers := []string{
		probe.Marker, "@example.test", "/config/", "postgres.test", "PRIVATE KEY",
		"30000000-0000-4000-8000-0000000000", string(read(t, i.scratch+"/probe/token")),
	}
	if token2, err := os.ReadFile(i.scratch + "/probe/token2"); err == nil && len(token2) > 0 {
		markers = append(markers, string(token2))
	}
	for _, marker := range markers {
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
	noCA := parseInvitationsConfig(t, settings)
	noCA.Postgres.CAFile = ""
	i.config = string(marshalInvitationsConfig(t, noCA))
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
	i.migrate(t, "invitations", "applied=0")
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
	invitationDiagnostic(t, logs, "write", "unavailable", pgerrcode.InsufficientPrivilege)
	invitationDiagnostic(t, logs, "read", "unavailable", pgerrcode.InsufficientPrivilege)
}
