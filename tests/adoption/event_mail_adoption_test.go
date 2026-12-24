//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.yaml.in/yaml/v2"

	"example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/examples/invitations/events/producer"
	eventsrepair "example.com/backend/examples/invitations/events/repair"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationEventMailAdoption(t *testing.T) {
	t.Parallel()
	l := newLab(t)
	platform := []string{
		"endpoint", "runtime", "secretfile", "tlsroots", "telemetry", "web", "postgres", "idempotency",
		"identity/bearer", "event", "outbox/record", "outbox/relay", "outbox/repair",
		"inbox/consume", "inbox/runner", "inbox/reconcile", "inbox/redrive", "jetstream", "jobs", "mail", "providerhttp", "recovery", "peer",
	}
	product := []string{
		"cmd", "internal", "migrations",
		"events/cmd", "events/api", "events/contract", "events/producer", "events/repair",
		"events/worker", "events/migrations", "events/mail", "jobs/prepare",
		"rpc/api", "rpc/mailserver",
	}
	files := []string{
		"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql",
		productService + "/verify.sql",
		productService + "/invitations.api",
		productService + "/events/buf.gen.yaml",
		productService + "/events/verify.sql",
		productService + "/rpc/buf.gen.yaml",
	}
	for _, file := range files {
		write(t, l.checkout+"/"+file, read(t, l.root+"/"+file))
	}
	for _, dir := range platform {
		check(t, os.CopyFS(l.checkout+"/internal/platform/"+dir, os.DirFS(l.root+"/internal/platform/"+dir)))
	}
	for _, dir := range product {
		check(t, os.CopyFS(l.checkout+"/"+productService+"/"+dir, os.DirFS(l.root+"/"+productService+"/"+dir)))
	}
	rewriteProduct(t, l.checkout)

	dir := l.checkout
	service := dir + "/" + productService
	invitationBindings(t, service)
	run(t, service+"/events", "buf", "generate", "api/events")
	run(t, service+"/rpc", "buf", "generate", "api/proto")
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir)
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/inbox/runner", Test: "TestExecuteReleasesStopAndClassifiesReasons"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/contract", Test: "TestCreatedContract"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/repair", Test: "TestRepairConfigAndApproval"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/cmd/publication-repair", Test: "TestPublicationRepairConfig"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/mail/subscriber", Test: "TestDecodeInvitationCreated"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/mail/cmd/subscriber", Test: "TestRunPreservesStartupCancellation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/mail/cmd/inbox-reconcile", Test: "TestReconcileCommandValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/mail/worker", Test: "TestPrepareRemoteOutcomes"},
	)

	checks := []struct {
		name     string
		pkg      string
		required []string
		forbid   []string
	}{
		{
			name:     "invitations-migrate",
			pkg:      "./" + productService + "/events/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/inbox/", "example.org/acme/internal/platform/peer"},
		},
		{
			name:     "invitations-api",
			pkg:      "./" + productService + "/events/cmd/api",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/peer", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:     "mail-source",
			pkg:      "./" + productService + "/events/cmd/mail-source",
			required: []string{"google.golang.org/grpc", "github.com/jackc/pgx/v5"},
			forbid:   []string{"github.com/pressly/goose/v3", "github.com/nats-io/", "github.com/riverqueue/", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp"},
		},
		{
			name:     "invitations-relay",
			pkg:      "./" + productService + "/events/cmd/worker",
			required: []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/peer"},
		},
		{
			name:     "publication-repair",
			pkg:      "./" + productService + "/events/cmd/publication-repair",
			required: []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/inbox/", "example.org/acme/internal/platform/peer"},
		},
		{
			name:     "mail-migrate",
			pkg:      "./" + productService + "/events/mail/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/"},
		},
		{
			name:     "mail-subscriber",
			pkg:      "./" + productService + "/events/mail/cmd/subscriber",
			required: []string{"github.com/nats-io/nats.go", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/internal/platform/recovery", "example.org/acme/internal/platform/mail/worker", "example.org/acme/internal/platform/mail/resend", "example.org/acme/internal/platform/mail/template", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/peer", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:     "inbox-reconcile",
			pkg:      "./" + productService + "/events/mail/cmd/inbox-reconcile",
			required: []string{"github.com/nats-io/nats.go", "github.com/jackc/pgx/v5"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/pressly/goose/v3", "github.com/riverqueue/", "example.org/acme/internal/platform/inbox/runner", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/peer", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:     "inbox-redrive",
			pkg:      "./" + productService + "/events/mail/cmd/inbox-redrive",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "example.org/acme/internal/platform/inbox/runner", "example.org/acme/internal/platform/mail/resend", "example.org/acme/internal/platform/mail/worker", "example.org/acme/internal/platform/providerhttp"},
		},
		{
			name:     "mail-recover",
			pkg:      "./" + productService + "/events/mail/cmd/mail-recover",
			required: []string{"google.golang.org/grpc", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/nats-io/", "github.com/pressly/goose/v3"},
		},
		{
			name:     "mail-worker",
			pkg:      "./" + productService + "/events/mail/cmd/worker",
			required: []string{"github.com/riverqueue/river", "google.golang.org/grpc"},
			forbid:   []string{"github.com/pressly/goose/v3", "github.com/nats-io/", "example.org/acme/internal/platform/inbox", "example.org/acme/internal/platform/delegation", "example.org/acme/internal/platform/identity/bearer"},
		},
	}
	for _, tc := range checks {
		deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", tc.pkg)))
		deps.Reject(t, "example.com/backend", "example.com/backend/")
		for _, bad := range tc.forbid {
			if strings.HasSuffix(bad, "/") {
				deps.Reject(t, bad)
			} else {
				deps.Reject(t, bad, bad+"/")
			}
		}
		bin := l.scratch + "/" + tc.name
		l.compile(t, dir, bin, "build", tc.pkg)
		info := adoptiontest.Binary(t, bin)
		for _, want := range tc.required {
			if !info.Has(want) {
				t.Fatalf("%s missing expected dependency %s", tc.name, want)
			}
		}
		for _, bad := range tc.forbid {
			if !strings.HasPrefix(bad, "example.org/") {
				info.Reject(t, bad)
			}
		}
	}

	hostBinDir := t.TempDir()
	for name, pkg := range map[string]string{
		"invitations-migrate": "./" + productService + "/events/cmd/migrate",
		"mail-migrate":        "./" + productService + "/events/mail/cmd/migrate",
		"inbox-reconcile":     "./" + productService + "/events/mail/cmd/inbox-reconcile",
		"publication-repair":  "./" + productService + "/events/cmd/publication-repair",
	} {
		run(t, dir, "go", "build", "-mod=readonly", "-o", filepath.Join(hostBinDir, name), pkg)
	}
	verifyAdoptedEventMailRuntime(t, dir, hostBinDir)
}

func verifyAdoptedEventMailRuntime(t *testing.T, productDir, binDir string) {
	t.Helper()
	service := filepath.Join(productDir, productService)
	assertMigrationPlan(t, service, filepath.Join(binDir, "invitations-migrate"), []string{"app", "worker"})
	assertMigrationPlan(t, filepath.Join(service, "events", "mail"), filepath.Join(binDir, "mail-migrate"), []string{"worker"})

	cluster := pgtest.StartFrom(t, productDir)
	server := broker.StartInvitations(t)

	cluster.Prepare(t, "invitations", "app,worker")
	runAdoptedMigrate(t, service, filepath.Join(binDir, "invitations-migrate"), cluster.Config("invitations_migrator"), "applied=4")
	runAdoptedMigrate(t, service, filepath.Join(binDir, "invitations-migrate"), cluster.Config("invitations_migrator"), "applied=0")

	cluster.Prepare(t, "mail", "worker")
	runAdoptedMigrate(t, filepath.Join(service, "events", "mail"), filepath.Join(binDir, "mail-migrate"), cluster.Config("mail_migrator"), "applied=10")
	runAdoptedMigrate(t, filepath.Join(service, "events", "mail"), filepath.Join(binDir, "mail-migrate"), cluster.Config("mail_migrator"), "applied=0")

	checkEventMailAdoptionGrants(t, cluster)
	verifyAdoptedInboxReconcile(t, cluster, server, filepath.Join(binDir, "inbox-reconcile"))
	verifyAdoptedPublicationRepair(t, cluster, server, filepath.Join(binDir, "publication-repair"))
}

func assertMigrationPlan(t *testing.T, dir, bin string, wantRoles []string) {
	t.Helper()
	raw := strings.TrimSpace(run(t, dir, bin, "--plan"))
	var plan struct {
		Roles []string `json:"roles"`
		River *struct {
			Line   string `json:"line"`
			Target int    `json:"target"`
		} `json:"river"`
	}
	if err := json.Unmarshal([]byte(raw), &plan); err != nil {
		t.Fatalf("%s --plan invalid JSON %q: %v", bin, raw, err)
	}
	if len(plan.Roles) != len(wantRoles) || plan.River == nil || plan.River.Line != "main" || plan.River.Target < 1 {
		t.Fatalf("%s --plan = %s, want roles=%v and main river target", bin, raw, wantRoles)
	}
	for i := range wantRoles {
		if plan.Roles[i] != wantRoles[i] {
			t.Fatalf("%s --plan roles = %v, want %v", bin, plan.Roles, wantRoles)
		}
	}
}

func runAdoptedMigrate(t *testing.T, dir, bin string, cfg postgres.Config, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin)
	cmd.Dir = dir
	cmd.Env = []string{
		"DATA_ADDRESS=" + cfg.Address,
		"DATA_PASSWORD_FILE=" + cfg.PasswordFile,
		"DATA_CA_FILE=" + cfg.CAFile,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s failed: %v: %s", bin, err, out)
	}
	if got := strings.TrimSpace(string(out)); got != want {
		t.Fatalf("%s output = %q, want %q", bin, got, want)
	}
}

func checkEventMailAdoptionGrants(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	assertAllowedSQL(t, ctx, cluster.DSN("invitations_worker"),
		"SELECT 1 FROM app.outbox_publication WHERE false",
		"INSERT INTO app.publication_repair SELECT * FROM app.publication_repair WHERE false",
	)
	assertDeniedSQL(t, ctx, cluster.DSN("invitations_worker"),
		"UPDATE app.publication_repair SET reason = reason WHERE false",
		"DELETE FROM app.publication_repair WHERE false",
		"SELECT 1 FROM app.invitations WHERE false",
	)
	assertDeniedSQL(t, ctx, cluster.DSN("invitations_app"),
		"SELECT 1 FROM app.outbox_publication WHERE false",
		"SELECT 1 FROM app.publication_repair WHERE false",
		"INSERT INTO app.publication_repair SELECT * FROM app.publication_repair WHERE false",
	)
	assertAllowedSQL(t, ctx, cluster.DSN("mail_worker"),
		"INSERT INTO app.inbox_subscription SELECT * FROM app.inbox_subscription WHERE false",
		"INSERT INTO app.inbox_reconcile_gaps (logical_consumer, stream_generation, from_sequence, to_sequence, reason) SELECT logical_consumer, stream_generation, from_sequence, to_sequence, reason FROM app.inbox_reconcile_gaps WHERE false",
	)
	assertDeniedSQL(t, ctx, cluster.DSN("mail_worker"),
		"UPDATE app.inbox_subscription SET start_sequence = start_sequence WHERE false",
		"INSERT INTO app.inbox_reconcile_gaps (logical_consumer, stream_generation, from_sequence, to_sequence, reason, state) SELECT logical_consumer, stream_generation, from_sequence, to_sequence, reason, state FROM app.inbox_reconcile_gaps WHERE false",
		"UPDATE app.inbox_reconcile_gaps SET state = state WHERE false",
	)

	assertCrossDBDenied(t, ctx, cluster.DSN("invitations_worker"), "mail")
	assertCrossDBDenied(t, ctx, cluster.DSN("invitations_app"), "mail")
	assertCrossDBDenied(t, ctx, cluster.DSN("mail_worker"), "invitations")
}

func assertAllowedSQL(t *testing.T, ctx context.Context, dsn string, statements ...string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	check(t, err)
	defer func() { check(t, conn.Close(ctx)) }()
	for _, stmt := range statements {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("allowed statement %q failed: %v", stmt, err)
		}
	}
}

func assertDeniedSQL(t *testing.T, ctx context.Context, dsn string, statements ...string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	check(t, err)
	defer func() { check(t, conn.Close(ctx)) }()
	for _, stmt := range statements {
		_, err := conn.Exec(ctx, stmt)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
			t.Fatalf("statement %q: got %v, want insufficient privilege 42501", stmt, err)
		}
	}
}

func assertCrossDBDenied(t *testing.T, ctx context.Context, dsn, peer string) {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	check(t, err)
	cfg.Database = peer
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err == nil {
		check(t, conn.Close(ctx))
		t.Fatalf("%s connected to %s", cfg.User, peer)
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
		t.Fatalf("%s connecting to %s: got %v, want insufficient privilege 42501", cfg.User, peer, err)
	}
}

func verifyAdoptedInboxReconcile(t *testing.T, cluster *pgtest.Cluster, server *broker.Server, bin string) {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "reconcile.yaml")
	rawCfg, err := yaml.Marshal(map[string]any{
		"Postgres":        cluster.Config("mail_worker"),
		"JetStream":       server.Config(broker.Recovery),
		"LogicalConsumer": subscriber.LogicalConsumer,
		"Durable":         subscriber.DefaultDurable,
		"Generation":      "g1",
	})
	check(t, err)
	check(t, os.WriteFile(cfgPath, rawCfg, 0o600))

	report := runAdoptedJSON[reconcile.Report](t, bin, "-f", cfgPath, "-init", "-start", "1", "-window", "0s")
	if report.Generation != "g1" || report.ThroughSequence != 0 || report.Captured != 0 || report.OpenRanges != 0 || report.Pending != 0 || !report.AdvisoriesAvailable {
		t.Fatalf("adopted inbox-reconcile -init report = %+v, want clean empty stream scan", report)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, cluster.DSN("mail_worker"))
	check(t, err)
	defer func() { check(t, conn.Close(ctx)) }()
	var registered bool
	check(t, conn.QueryRow(ctx, `SELECT count(*) = 1 FROM app.inbox_subscription
		WHERE logical_consumer = $1 AND stream_generation = 'g1' AND start_sequence = 1`,
		subscriber.LogicalConsumer).Scan(&registered))
	if !registered {
		t.Fatal("adopted inbox-reconcile did not register app.inbox_subscription")
	}

	second := runAdoptedJSON[reconcile.Report](t, bin, "-f", cfgPath, "-window", "0s")
	if second.Generation != "g1" || second.ThroughSequence != 0 || second.Captured != 0 || second.OpenRanges != 0 || second.Pending != 0 || !second.AdvisoriesAvailable {
		t.Fatalf("adopted inbox-reconcile steady-state report = %+v, want clean report", second)
	}
}

func verifyAdoptedPublicationRepair(t *testing.T, cluster *pgtest.Cluster, server *broker.Server, bin string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	enqueue, err := producer.New()
	check(t, err)
	appConn, err := pgx.Connect(ctx, cluster.DSN("invitations_app"))
	check(t, err)
	tx, err := appConn.Begin(ctx)
	check(t, err)
	check(t, enqueue(ctx, tx, uuid.Must(uuid.NewV7()).String()))
	check(t, tx.Commit(ctx))
	check(t, appConn.Close(ctx))

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	var jobID int64
	var eventID string
	check(t, admin.QueryRow(ctx, `SELECT job_id, event_id::text FROM app.outbox_publication`).Scan(&jobID, &eventID))
	_, err = admin.Exec(ctx, `UPDATE app.river_job
		SET state = 'discarded', attempt = 1, max_attempts = 1,
			attempted_at = now(), finalized_at = now()
		WHERE id = $1`, jobID)
	check(t, err)

	workDir := t.TempDir()
	approvalPath := filepath.Join(workDir, "approval.json")
	cfgPath := filepath.Join(workDir, "repair.yaml")
	rawCfg, err := yaml.Marshal(map[string]any{
		"Postgres":     cluster.Config("invitations_worker"),
		"JetStream":    server.Config(broker.Recovery),
		"Operator":     "ops-invitations",
		"ApprovalFile": approvalPath,
	})
	check(t, err)
	check(t, os.WriteFile(cfgPath, rawCfg, 0o600))

	writeApproval := func(action, outcome string) {
		raw, err := json.Marshal(eventsrepair.Approval{
			ID:               uuid.Must(uuid.NewV7()).String(),
			JobID:            jobID,
			EventID:          eventID,
			State:            "discarded",
			Attempt:          1,
			Actor:            "ops-invitations",
			Action:           action,
			Reason:           "adoption verification",
			DependentOutcome: outcome,
		})
		check(t, err)
		check(t, os.WriteFile(approvalPath, raw, 0o600))
	}

	writeApproval(eventsrepair.ActionInspect, "")
	inspectReport := runAdoptedJSON[eventsrepair.Report](t, bin, "-f", cfgPath)
	if inspectReport.JobID != jobID || inspectReport.Action != eventsrepair.ActionInspect ||
		!inspectReport.HistoryComplete || inspectReport.AcceptedSeq != 0 ||
		!inspectReport.EligibleForRetry || inspectReport.NextAction != eventsrepair.NextRetryOrDispose {
		t.Fatalf("adopted publication-repair inspect report = %+v", inspectReport)
	}

	writeApproval(eventsrepair.ActionRetry, "mail_not_sent")
	retryReport := runAdoptedJSON[eventsrepair.Report](t, bin, "-f", cfgPath)
	if retryReport.JobID != jobID || retryReport.Action != eventsrepair.ActionRetry ||
		retryReport.EligibleForRetry || retryReport.NextAction != eventsrepair.NextMonitorRelay {
		t.Fatalf("adopted publication-repair retry report = %+v", retryReport)
	}

	var ok bool
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) = 2 FROM app.publication_repair WHERE job_id = $1)
		AND (SELECT state = 'available' AND max_attempts = 2 FROM app.river_job WHERE id = $1)`, jobID).Scan(&ok))
	if !ok {
		t.Fatal("adopted publication-repair did not record evidence and re-arm the river job")
	}
}

func runAdoptedJSON[T any](t *testing.T, bin string, args ...string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s %v failed: %v\nstdout: %s\nstderr: %s", bin, args, err, stdout.Bytes(), stderr.Bytes())
	}
	var out T
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("%s %v invalid JSON %q: %v", bin, args, stdout.Bytes(), err)
	}
	return out
}
