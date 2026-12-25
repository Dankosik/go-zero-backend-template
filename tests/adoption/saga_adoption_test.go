//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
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
		"regfile", "runtime", "secretfile", "telemetry", "tlsroots", "web",
	}
	for _, rel := range platformDirs {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), nil)
	}
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "examples", "inventory"), filepath.Join(dir, "services", "inventory"), map[string]bool{
		"integration": true,
	})
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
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
		!slices.Equal(payPlan.Roles, []string{"app", "worker"}) ||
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
}
