//go:build integration

package adoption_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

var ipv4Pattern = regexp.MustCompile(`\b(\d+\.){3}\d+\b`)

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
	Postgres           servicePostgresYAML       `yaml:"Postgres"`
	Telemetry          *invitationsTelemetryYAML `yaml:"Telemetry,omitempty"`
}

func parseInvitationsConfig(t *testing.T, raw []byte) invitationsYAMLConfig {
	t.Helper()
	var cfg invitationsYAMLConfig
	unmarshalStrictYAML(t, raw, &cfg)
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
	provider   *identitytest.Provider
	baseConfig invitationsYAMLConfig
}

const invitationDB = "postgres.test:5432"

func TestInvitations(t *testing.T) {
	i := adoptInvitations(t, "")
	if !t.Run("schema", i.schema) {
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
	raw := read(t, i.checkout+"/"+productService+"/cmd/api/invitations.yaml")
	t.Logf("settings=sha256:%x", sha256.Sum256(raw))
	i.baseConfig = parseInvitationsConfig(t, raw)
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

func (i *invitations) startApp(t *testing.T, binary, cfgName string, cfg invitationsYAMLConfig) string {
	t.Helper()
	write(t, filepath.Join(i.scratch, "invitations_app", cfgName), marshalInvitationsConfig(t, cfg))
	return i.start(t, "65532:65532", "/app", []string{
		"--pid", "container:" + i.network,
		"--mount", bind(binary, "/app"),
		"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
		"--mount", bind(i.scratch+"/invitations_app", "/config"),
	}, i.runtime, "-f", "/config/"+cfgName)
}

func (i *invitations) serveInvitations(t *testing.T, address string) string {
	t.Helper()
	cfg := i.baseConfig
	cfg.Postgres.Address = address
	return i.startApp(t, i.scratch+"/api", "service.yaml", cfg)
}

func (i *invitations) output(t *testing.T, id string) string {
	t.Helper()
	logs, err := exec.CommandContext(t.Context(), "docker", "logs", id).CombinedOutput()
	check(t, err)
	if ipv4Pattern.Match(logs) {
		t.Fatal("raw address in application output")
	}
	markers := []string{
		probe.Marker, "@example.test", "/config/", "postgres.test", "PRIVATE KEY",
		"30000000-0000-4000-8000-0000000000", string(read(t, i.scratch+"/probe/token")),
	}
	if token2, err := os.ReadFile(i.scratch + "/probe/token2"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	} else if len(token2) > 0 {
		markers = append(markers, string(token2))
	}
	for _, marker := range markers {
		if bytes.Contains(logs, []byte(marker)) {
			t.Fatal("sensitive Invitations process output")
		}
	}
	return string(logs)
}

func (i *invitations) createInvitation(t *testing.T) {
	id := i.serveInvitations(t, invitationDB)
	i.probe(t, "TestInvitationCreate")
	saved := i.psql(t, "invitations", "SELECT id FROM app.invitations")
	write(t, i.scratch+"/probe/id", []byte(saved))
	i.probe(t, "TestInvitationRead")
	stop(t, id)
	i.output(t, id)
}

func (i *invitations) restart(t *testing.T) {
	id := i.serveInvitations(t, invitationDB)
	i.probe(t, "TestInvitationRead")
	state := instance(t, id)
	check(t, probe.StopPostgres(i.pg))
	i.probe(t, "TestInvitationOffline")
	docker(t, "start", i.pg)
	probe.WaitPostgres(t, i.pg)
	i.probe(t, "TestInvitationRestored")
	if instance(t, id) != state {
		t.Fatal("API restarted during database recovery")
	}
	stop(t, id)
	i.output(t, id)
}
