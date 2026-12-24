//go:build integration

package adoption_test

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInventoryPaymentsSagaAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	platformDirs := []string{
		"endpoint", "event", "idempotency", "inbox/consume", "inbox/runner", "inbox/reconcile", "inbox/redrive",
		"jetstream", "jobs", "outbox/record", "outbox/relay", "postgres", "providerhttp", "recovery",
		"runtime", "secretfile", "telemetry", "tlsroots", "web",
	}
	for _, rel := range platformDirs {
		copyTreeSkip(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), nil)
	}
	copyTreeSkip(t, filepath.Join(root, "examples", "inventory"), filepath.Join(dir, "services", "inventory"), map[string]bool{
		"integration": true,
	})
	copyTreeSkip(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
		"integration": true,
	})
	check(t, os.RemoveAll(filepath.Join(dir, "services", "payments", "events", "gen")))

	rewriteProduct(t, dir,
		"example.com/backend/examples/inventory", "example.org/acme/services/inventory",
		"example.com/backend/examples/payments", "example.org/acme/services/payments",
	)

	run(t, filepath.Join(dir, "services", "payments", "events"), "buf", "generate", "api/events")
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./services/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/internal/stock", Test: "TestValidReasonRejectsTimeoutAndWrongOutcome"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/outcome", Test: "TestEncodeRoundTrip"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/outcome", Test: "TestEncodeRejectsInvalidOutcomes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestDecodeAcceptsValidOutcomes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestDecodeRejectsInvalidPayloadsAndEnvelopes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestConstructorsAndAuthorizerFailClosed"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/cmd/worker", Test: "TestWorkerConfigLoadsExampleYAML"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/cmd/worker", Test: "TestPrepareSagaPaymentRejectsLegacyMissingOrderID"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/worker", Test: "TestRelayConfigLoadsExampleYAML"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/worker", Test: "TestRelayRunFailClosed"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/cmd/subscriber", Test: "TestSubscriberConfigLoadsExampleYAML"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/cmd/subscriber", Test: "TestRunRejectsInvalidConfig"},
	)

	checks := []struct {
		name     string
		pkg      string
		required []string
		forbid   []string
	}{
		{
			name:     "payments-api",
			pkg:      "./services/payments/cmd/api",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/providerhttp", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-worker",
			pkg:      "./services/payments/events/cmd/worker",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-relay",
			pkg:      "./services/payments/events/cmd/relay",
			required: []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/internal/platform/providerhttp", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/recover", "example.org/acme/services/inventory"},
		},
		{
			name:     "payment-recover",
			pkg:      "./services/payments/events/cmd/payment-recover",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-migrate",
			pkg:      "./services/payments/events/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/inventory"},
		},
		{
			name:     "inventory-migrate",
			pkg:      "./services/inventory/events/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3"},
			forbid:   []string{"github.com/riverqueue/", "github.com/nats-io/", "example.org/acme/internal/platform/providerhttp", "example.org/acme/services/payments"},
		},
		{
			name:     "inventory-subscriber",
			pkg:      "./services/inventory/events/cmd/subscriber",
			required: []string{"github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/recovery", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/payments/enqueue"},
		},
		{
			name:     "inventory-inbox-redrive",
			pkg:      "./services/inventory/events/cmd/inbox-redrive",
			required: []string{"github.com/jackc/pgx/v5"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/inbox/runner", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/payments/enqueue"},
		},
		{
			name:     "inventory-inbox-reconcile",
			pkg:      "./services/inventory/events/cmd/inbox-reconcile",
			required: []string{"github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/providerhttp", "example.org/acme/internal/platform/inbox/runner", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/payments/enqueue"},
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
		outBin := filepath.Join(binDir, tc.name)
		run(t, dir, "go", "build", "-mod=readonly", "-o", outBin, tc.pkg)
		info := adoptiontest.Binary(t, outBin)
		for _, req := range tc.required {
			if !info.Has(req) {
				t.Fatalf("%s missing required module %s", tc.name, req)
			}
		}
		for _, bad := range tc.forbid {
			if !strings.HasPrefix(bad, "example.org/") {
				info.Reject(t, bad)
			}
		}
	}
	invPlan := strings.TrimSpace(run(t, filepath.Join(dir, "services", "inventory"), filepath.Join(binDir, "inventory-migrate"), "--plan"))
	if invPlan != `{"roles":["app","worker"]}` {
		t.Fatalf("unexpected inventory-migrate --plan output: %s", invPlan)
	}
	var payPlan struct {
		Roles []string `json:"roles"`
		River *struct {
			Line   string `json:"line"`
			Target int    `json:"target"`
		} `json:"river"`
	}
	payPlanRaw := strings.TrimSpace(run(t, filepath.Join(dir, "services", "payments"), filepath.Join(binDir, "payments-migrate"), "--plan"))
	if err := json.Unmarshal([]byte(payPlanRaw), &payPlan); err != nil ||
		len(payPlan.Roles) != 2 || payPlan.Roles[0] != "app" || payPlan.Roles[1] != "worker" ||
		payPlan.River == nil || payPlan.River.Line != "main" || payPlan.River.Target < 1 {
		t.Fatalf("unexpected payments-migrate --plan output: %s (err=%v)", payPlanRaw, err)
	}

	cluster := pgtest.StartFrom(t, dir)
	for _, owner := range []string{"inventory", "payments"} {
		cluster.Prepare(t, owner, "app,worker")
		cfg := cluster.Config(owner + "_migrator")
		cmd := exec.CommandContext(t.Context(), filepath.Join(binDir, owner+"-migrate"))
		cmd.Dir = filepath.Join(dir, "services", owner)
		cmd.Env = []string{"DATA_ADDRESS=" + cfg.Address, "DATA_PASSWORD_FILE=" + cfg.PasswordFile, "DATA_CA_FILE=" + cfg.CAFile}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s migration failed: %v: %s", owner, err, out)
		}
	}
	checkSagaGrants(t, cluster, "inventory", "payments", "INSERT INTO app.inbox SELECT * FROM app.inbox WHERE false")
	checkSagaGrants(t, cluster, "payments", "inventory", "INSERT INTO app.outbox_publication SELECT * FROM app.outbox_publication WHERE false")

	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN("inventory"))
	check(t, err)
	_, err = admin.Exec(t.Context(), "REVOKE UPDATE (available) ON app.stock_item FROM inventory_worker")
	check(t, err)
	server := broker.StartPayments(t)
	setup, err := json.Marshal(map[string]any{
		"Postgres":   cluster.Config("inventory_worker"),
		"JetStream":  server.Config(broker.Subscriber),
		"MonitorURL": server.MonitorURL,
	})
	check(t, err)
	const subscriber = "services/inventory/events/cmd/subscriber"
	write(t, filepath.Join(dir, subscriber, "startup.json"), setup)
	write(t, filepath.Join(dir, subscriber, "startup_test.go"), read(t, "testdata/saga/subscriber_test.go"))
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-run", "^TestStartupFailureClosesConnections$", "./" + subscriber},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + subscriber, Test: "TestStartupFailureClosesConnections"})

	_, err = admin.Exec(t.Context(), "GRANT UPDATE (available) ON app.stock_item TO inventory_worker")
	check(t, err)
	check(t, admin.Close(t.Context()))
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-run", "^TestStartupBindFailureClosesBothConnections$", "./" + subscriber},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + subscriber, Test: "TestStartupBindFailureClosesBothConnections"})
}

func checkSagaGrants(t *testing.T, cluster *pgtest.Cluster, owner, peer, statement string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, role := range []string{"worker", "app"} {
		login := owner + "_" + role
		cfg, err := pgx.ParseConfig(cluster.DSN(login))
		check(t, err)
		conn, err := pgx.ConnectConfig(ctx, cfg)
		check(t, err)
		_, err = conn.Exec(ctx, statement)
		check(t, conn.Close(ctx))
		if role == "worker" {
			if err != nil {
				t.Fatalf("%s cannot read and insert using %q: %v", login, statement, err)
			}
		} else if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
			t.Fatalf("%s executing %q: got %v, want insufficient privilege", login, statement, err)
		}

		cfg.Database = peer
		conn, err = pgx.ConnectConfig(ctx, cfg)
		if err == nil {
			check(t, conn.Close(ctx))
			t.Fatalf("%s connected to %s", login, peer)
		}
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
			t.Fatalf("%s connecting to %s: got %v, want insufficient privilege", login, peer, err)
		}
	}
}

func copyTreeSkip(t *testing.T, src, dst string, skipDirs map[string]bool) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDirs != nil && skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o750)
		}
		if strings.HasSuffix(d.Name(), "_test.go") && strings.Contains(src, filepath.Join("internal", "platform")) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
	check(t, err)
}
