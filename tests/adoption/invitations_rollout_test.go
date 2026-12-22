//go:build integration

package adoption_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationsRollout(t *testing.T) {
	t.Parallel()
	i := adoptInvitations(t, "")
	i.migrate(t, "invitations", "applied=2")
	i.psql(t, "invitations", "GRANT CONNECT ON DATABASE invitations TO invitations_app")
	i.seedInvitations(t)

	v1Bin := i.scratch + "/api"
	v2Bin := i.scratch + "/api_v2"
	v2Dir := i.scratch + "/v2_checkout"
	check(t, os.CopyFS(v2Dir, os.DirFS(i.checkout)))
	write(t, v2Dir+"/"+productService+"/internal/svc/email.go", []byte(`package svc

import "strings"

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test" &&
		(!strings.Contains(local, "+") || strings.HasSuffix(local, "+invite") || strings.HasSuffix(local, "+rollout"))
}
`))
	i.compile(t, v2Dir, v2Bin, "build", "./"+productService+"/cmd/api")
	if sha256.Sum256(read(t, v1Bin)) == sha256.Sum256(read(t, v2Bin)) {
		t.Fatal("predecessor and candidate binaries are identical")
	}

	i.issueSecondToken(t)

	configFor := func(listenOn, dbAddress, caFile, issuerCA, certFile, keyFile string) string {
		return strings.NewReplacer(
			"MaxConns: 1", "MaxConns: 2",
			"ListenOn: 127.0.0.1:8443", "ListenOn: "+listenOn,
			invitationDB, dbAddress,
			"CAFile: /config/ca.crt", "CAFile: "+caFile,
			"CAFile: /config/issuer.crt", "CAFile: "+issuerCA,
			"CertFile: /config/server.crt", "CertFile: "+certFile,
			"KeyFile: /config/server.key", "KeyFile: "+keyFile,
		).Replace(i.config)
	}

	serveBinary := func(binary, cfgName, cfgBody string) string {
		t.Helper()
		write(t, i.scratch+"/invitations_app/"+cfgName, []byte(cfgBody))
		return i.start(t, "65532:65532", "/app", []string{
			"--pid", "container:" + i.network,
			"--mount", bind(binary, "/app"),
			"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
			"--mount", bind(i.scratch+"/invitations_app", "/config"),
		}, i.runtime, "-f", "/config/"+cfgName)
	}

	v1Cfg := configFor("127.0.0.1:8443", invitationDB, "/config/ca.crt", "/config/issuer.crt", "/config/server.crt", "/config/server.key")
	v2Cfg := configFor("127.0.0.1:8444", invitationDB, "/config/ca.crt", "/config/issuer.crt", "/config/server.crt", "/config/server.key")

	v1 := serveBinary(v1Bin, "v1.yaml", v1Cfg)
	i.probe(t, "TestRolloutCreateA")

	t.Run("invalidV2Trust", func(t *testing.T) {
		writeExpiredCert(t, i.scratch+"/invitations_app/expired.crt", i.scratch+"/invitations_app/expired.key")
		for _, tc := range []struct {
			name, cfg, cause string
		}{
			{
				"expiredCert",
				configFor("127.0.0.1:8444", invitationDB, "/config/ca.crt", "/config/issuer.crt", "/config/expired.crt", "/config/expired.key"),
				"trust_unavailable",
			},
			{
				"wrongIdentityCA",
				configFor("127.0.0.1:8444", invitationDB, "/config/ca.crt", "/config/ca.crt", "/config/server.crt", "/config/server.key"),
				"trust_unavailable",
			},
			{
				"wrongPostgresCA",
				configFor("127.0.0.1:8444", invitationDB, "/config/issuer.crt", "/config/issuer.crt", "/config/server.crt", "/config/server.key"),
				"postgres_unavailable",
			},
		} {
			bad := serveBinary(v2Bin, "v2_bad.yaml", tc.cfg)
			expectExit(t, bad, 1)
			logs := i.output(t, bad)
			if !strings.Contains(logs, "cause="+tc.cause) {
				t.Fatalf("%s: expected cause=%s in %s", tc.name, tc.cause, logs)
			}
			if i.psql(t, "invitations", "SELECT count(*)<=2 FROM pg_stat_activity WHERE usename='invitations_app'") != "t" {
				t.Fatalf("%s: failed candidate leaked database sessions", tc.name)
			}
			i.probe(t, "TestRolloutV1ServesA")
		}
	})

	v2 := serveBinary(v2Bin, "v2.yaml", v2Cfg)
	t.Run("overlap", func(t *testing.T) {
		i.probe(t, "TestRolloutOverlap")
	})

	stop(t, v1)
	_ = i.output(t, v1)

	refFor := func(key string) string {
		return idempotency.Scope{
			TenantID:    "10000000-0000-4000-8000-000000000001",
			PrincipalID: "20000000-0000-4000-8000-000000000001",
			Operation:   "invitations.create",
			Key:         key,
		}.Ref()
	}
	refA := refFor("30000000-0000-4000-8000-000000000011")
	refB := refFor("30000000-0000-4000-8000-000000000012")
	refC := refFor("30000000-0000-4000-8000-000000000013")
	refD := refFor("30000000-0000-4000-8000-000000000014")

	if !t.Run("commitLossDrain", func(t *testing.T) {
		client := i.startProbe(t, "TestRolloutCommitLossDrain")
		waitLog(t, client, "database endpoint ready")
		v1RelayCfg := configFor("127.0.0.1:8443", "127.0.0.1:55432", "/config/ca.crt", "/config/issuer.crt", "/config/server.crt", "/config/server.key")
		v1Relay := serveBinary(v1Bin, "v1.yaml", v1RelayCfg)
		result(t, client, "TestRolloutCommitLossDrain")
		expectExit(t, v1Relay, 0)
		logs := i.output(t, v1Relay)
		if !strings.Contains(logs, "invitations phase=users_done acquired=0") {
			t.Fatal("missing drained users_done phase in v1 logs")
		}
		requireHTTPEvent(t, logs, httpLogEvent{
			Status: 500, Code: "outcome_unknown", CallerKind: "user", AccessReason: "allowed",
			OpRef: refB, OpOutcome: "unknown",
		})
		requirePostgresOpEvent(t, logs, refB, "commit", "outcome_unknown")
	}) {
		return
	}

	v1Again := serveBinary(v1Bin, "v1.yaml", v1Cfg)
	t.Run("recoverPreCommitAndRevoke", func(t *testing.T) {
		i.probe(t, "TestRolloutRecoverPreCommitAndRevoke")
	})

	stop(t, v2)
	v2Logs := i.output(t, v2)
	for _, want := range []httpLogEvent{
		{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refB, OpOutcome: "replayed"},
		{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refC, OpOutcome: "created"},
		{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refD, OpOutcome: "created"},
		{Status: 403, Code: "forbidden", CallerKind: "user", AccessReason: "replay_denied", OpRef: refB, OpOutcome: "denied"},
		{Status: 403, Code: "forbidden", CallerKind: "user", AccessReason: "action_denied"},
	} {
		requireHTTPEvent(t, v2Logs, want)
	}

	t.Run("compatibleRollbackAndPolicyBoundary", func(t *testing.T) {
		i.probe(t, "TestRolloutCompatibleRollback")
		stop(t, v1Again)
		v1Logs := i.output(t, v1Again)
		for _, want := range []httpLogEvent{
			{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refA, OpOutcome: "replayed"},
			{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refB, OpOutcome: "replayed"},
			{Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refC, OpOutcome: "replayed"},
			{Status: 403, Code: "forbidden", CallerKind: "user", AccessReason: "resource_denied", OpRef: refD, OpOutcome: "denied"},
		} {
			requireHTTPEvent(t, v1Logs, want)
		}

		v2Recovered := serveBinary(v2Bin, "v2.yaml", v2Cfg)
		i.probe(t, "TestRolloutPolicyForwardRecovery")
		stop(t, v2Recovered)
		v2RecoveredLogs := i.output(t, v2Recovered)
		requireHTTPEvent(t, v2RecoveredLogs, httpLogEvent{
			Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refD, OpOutcome: "replayed",
		})
	})

	t.Run("receiptFormatBoundary", func(t *testing.T) {
		v1Format := serveBinary(v1Bin, "v1.yaml", v1Cfg)
		i.probe(t, "TestRolloutReceiptFormatBoundary")
		stop(t, v1Format)
		v1FormatLogs := i.output(t, v1Format)
		requireHTTPEvent(t, v1FormatLogs, httpLogEvent{
			Status: 500, Code: "outcome_unknown", CallerKind: "user", AccessReason: "allowed",
			OpRef: refB, OpOutcome: "unknown",
		})

		v2Format := serveBinary(v2Bin, "v2.yaml", v2Cfg)
		i.probe(t, "TestRolloutReceiptFormatRepair")
		stop(t, v2Format)
		v2FormatLogs := i.output(t, v2Format)
		requireHTTPEvent(t, v2FormatLogs, httpLogEvent{
			Status: 201, CallerKind: "user", AccessReason: "allowed", OpRef: refB, OpOutcome: "replayed",
		})
	})

	check(t, probe.StopPostgres(i.pg))
}

func (i *invitations) issueSecondToken(t *testing.T) {
	t.Helper()
	token1 := string(read(t, i.scratch+"/probe/token"))
	token2 := i.provider.SignAccess(t, map[string]any{
		"iss": invitationIssuer,
		"jti": "rollout-fresh-token",
		"exp": time.Now().Add(2 * time.Hour).Unix(),
	})
	if token2 == token1 {
		t.Fatal("fresh rollout token matched initial token")
	}
	write(t, i.scratch+"/probe/token2", []byte(token2))
}

func writeExpiredCert(t *testing.T, certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(99),
		Subject:      pkix.Name{CommonName: "expired.test"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    now.Add(-2 * time.Hour),
		NotAfter:     now.Add(-time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	check(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	check(t, err)
	write(t, certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	write(t, keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
}
