//go:build integration

package adoption_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationEventMailAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()
	platform := append(invitationPlatform(),
		"event", "outbox/record", "outbox/relay",
		"inbox/consume", "inbox/runner", "jetstream", "jobs", "mail", "peer", "worker",
	)
	product := []string{
		"api", "cmd", "internal", "migrations",
		"events/cmd", "events/api", "events/contract", "events/producer",
		"events/worker", "events/migrations", "events/mail", "jobs/intent", "jobs/prepare",
		"rpc/api", "rpc/mailserver",
	}
	files := []string{
		"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql",
		productService + "/migrations.go",
		productService + "/verify.sql",
		productService + "/events/buf.gen.yaml",
		productService + "/events/migrations.go",
		productService + "/events/verify.sql",
		productService + "/rpc/buf.gen.yaml",
	}
	for _, file := range files {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range platform {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	for _, sub := range product {
		check(t, os.CopyFS(filepath.Join(dir, productService, sub), os.DirFS(filepath.Join(root, productService, sub))))
	}
	rewriteProduct(t, dir)

	service := filepath.Join(dir, productService)
	invitationBindings(t, root, dir, productService)
	regenerateProto(t, filepath.Join(service, "events"), "api/events", "internal/gen")
	regenerateProto(t, filepath.Join(service, "rpc"), "api/proto", "gen")
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir)
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/inbox/runner", Test: "TestExecuteReleasesStopAndClassifiesReasons"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/worker", Test: "TestRunLifecycleAndDrainTimeoutLeakGuard"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/contract", Test: "TestCreatedContract"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/mail/worker", Test: "TestPrepareRemoteOutcomes"},
	)

	verifyAdoptedCommands(t, dir, binDir, []adoptedCommandSpec{
		{
			name:       "invitations-migrate",
			pkg:        "./" + productService + "/events/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/inbox/",
				"example.org/acme/internal/platform/peer",
			},
		},
		{
			name:       "invitations-api",
			pkg:        "./" + productService + "/events/cmd/api",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/peer",
				"example.org/acme/internal/platform/delegation",
			},
		},
		{
			name:       "mail-source",
			pkg:        "./" + productService + "/events/cmd/mail-source",
			reqMods:    []string{"google.golang.org/grpc", "github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/", "github.com/riverqueue/"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/",
			},
		},
		{
			name:       "invitations-relay",
			pkg:        "./" + productService + "/events/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/peer",
			},
		},
		{
			name:       "mail-migrate",
			pkg:        "./" + productService + "/events/mail/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/"},
		},
		{
			name:       "mail-subscriber",
			pkg:        "./" + productService + "/events/mail/cmd/subscriber",
			reqMods:    []string{"github.com/nats-io/nats.go", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/worker",
				"example.org/acme/internal/platform/mail/resend",
				"example.org/acme/internal/platform/mail/smtp",
				"example.org/acme/internal/platform/mail/template",
				"example.org/acme/internal/platform/peer",
				"example.org/acme/internal/platform/delegation",
			},
		},
		{
			name:       "mail-worker",
			pkg:        "./" + productService + "/events/mail/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river", "google.golang.org/grpc"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/inbox",
				"example.org/acme/internal/platform/delegation",
				"example.org/acme/internal/platform/identity/bearer",
			},
		},
	})

	assertMigrationPlan(t, service, filepath.Join(binDir, "invitations-migrate"), []string{"app", "worker"}, true)
	assertMigrationPlan(t, filepath.Join(service, "events", "mail"), filepath.Join(binDir, "mail-migrate"), []string{"worker"}, true)

	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "invitations", "app,worker")
	cluster.Prepare(t, "mail", "worker")
	for _, owner := range []string{"invitations", "mail"} {
		migrate := filepath.Join(binDir, owner+"-migrate")
		runAdoptedMigrate(t, migrate, dir, cluster.Config(owner+"_migrator"), "applied=3")
		runAdoptedMigrate(t, migrate, dir, cluster.Config(owner+"_migrator"), "applied=0")
	}
	invitations := adoptionAdmin(t, cluster, "invitations")
	mail := adoptionAdmin(t, cluster, "mail")
	id := createEventInvitation(t, dir, binDir, cluster, invitations)
	var eventID string
	check(t, invitations.QueryRow(t.Context(), `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND state='available' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, id).Scan(&eventID))
	brk := broker.StartInvitations(t)
	relay := startAdopted(t, dir, binDir, "invitations-relay", hostProcConfig{}, map[string]any{
		"Postgres": cluster.Config("invitations_worker"), "JetStream": brk.Config(broker.Publisher),
	})
	pgtest.AwaitSQL(t, invitations, 20*time.Second, 50*time.Millisecond, `SELECT state='completed'
		AND metadata->'publication'->>'stream'='INVITATIONS' AND metadata->'publication'->>'sequence'='1'
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	stopHostProc(t, relay, "invitations-relay")

	const durable = "MAIL_INVITATION_CREATED"
	consumeAndReplay(t, brk, "INVITATIONS", durable, func() *probe.Process {
		return startAdopted(t, dir, binDir, "mail-subscriber", hostProcConfig{}, map[string]any{
			"Postgres": cluster.Config("mail_worker"), "JetStream": brk.Config(broker.MailSubscriber),
			"LogicalConsumer": "mail.invitation_created", "Durable": durable, "Generation": "g1",
		})
	}, func() {
		var queued bool
		check(t, mail.QueryRow(t.Context(), `SELECT
			(SELECT count(*)=1 AND bool_and(event_id=$1 AND stream_sequence=1) FROM app.inbox)
			AND NOT EXISTS (SELECT FROM app.inbox_quarantine)
			AND (SELECT count(*)=1 AND bool_and(source_id=$2 AND status='pending') FROM app.mail_deliveries)
			AND (SELECT count(*)=1 AND bool_and(args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries))
				FROM app.river_job WHERE queue='mail')`, eventID, id).Scan(&queued))
		if !queued {
			t.Fatal("expected one matching Inbox receipt, delivery and mail job")
		}
	})
}

func createEventInvitation(t *testing.T, dir, binDir string, cluster *pgtest.Cluster, db *pgx.Conn) string {
	t.Helper()
	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	team := uuid.New().String()
	_, err := db.Exec(t.Context(), `WITH account AS (
		INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2) RETURNING account_id
	) INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		SELECT $3,account_id,true,true,true FROM account`, issuer.Issuer, uuid.New(), team)
	check(t, err)

	certs := t.TempDir()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(probe.IssueTLS(t, certs, "api")) {
		t.Fatal("invalid Invitations test CA")
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
	}}
	defer client.CloseIdleConnections()
	ca := filepath.Join(certs, "issuer.crt")
	write(t, ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}))
	addr := freeLoopbackAddr(t)
	url := "https://" + addr
	api := startAdopted(t, dir, binDir, "invitations-api", hostProcConfig{client: client, readyURL: url}, map[string]any{
		"ListenOn": addr, "TimeoutMillis": 2000, "MaxBytes": 4096, "MaxConcurrent": 8, "ShutdownWaitMillis": 5000,
		"TLS":      bookingTLSConfig{CertFile: certs + "/api/server.crt", KeyFile: certs + "/api/server.key"},
		"Identity": bookingIdentityConfig{Issuer: issuer.Issuer, CAFile: ca, ClientID: "team-web", Audience: "team-api"},
		"TeamID":   team, "Postgres": cluster.Config("invitations_app"),
	})
	token := issuer.Access(t, "admin", "device", "team-api")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/invitations", strings.NewReader(`{"email":"mail@example.test","source":"adoption"}`))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	if resp.StatusCode != http.StatusCreated || json.UnmarshalRead(io.LimitReader(resp.Body, 4096), &created) != nil ||
		created.ID == "" || resp.Header.Get("Location") != "/v1/invitations/"+created.ID {
		t.Fatalf("invalid invitation response, status %d", resp.StatusCode)
	}
	stopHostProc(t, api, "invitations-api", token, "mail@example.test")
	return created.ID
}
