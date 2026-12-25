//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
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
		"runtime", "secretfile", "telemetry", "tlsroots", "web",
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
		pathRewrite{old: "example.com/backend/examples/inventory", new: "example.org/acme/services/inventory"},
		pathRewrite{old: "example.com/backend/examples/payments", new: "example.org/acme/services/payments"},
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

	verifyAdoptedCommands(t, dir, binDir, []adoptedCommandSpec{
		{
			name:       "payments-api",
			pkg:        "./services/payments/cmd/api",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/payments/recover",
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "payments-worker",
			pkg:        "./services/payments/events/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"example.org/acme/services/inventory"},
		},
		{
			name:       "payments-relay",
			pkg:        "./services/payments/events/cmd/relay",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/payments/recover",
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "payment-recover",
			pkg:        "./services/payments/events/cmd/payment-recover",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "payments-migrate",
			pkg:        "./services/payments/events/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "inventory-migrate",
			pkg:        "./services/inventory/events/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/services/payments",
			},
		},
		{
			name:       "inventory-subscriber",
			pkg:        "./services/inventory/events/cmd/subscriber",
			reqMods:    []string{"github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/recovery",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/payments/recover",
				"example.org/acme/services/payments/enqueue",
			},
		},
		{
			name:       "inventory-inbox-redrive",
			pkg:        "./services/inventory/events/cmd/inbox-redrive",
			reqMods:    []string{"github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/inbox/runner",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/payments/recover",
				"example.org/acme/services/payments/enqueue",
			},
		},
		{
			name:       "inventory-inbox-reconcile",
			pkg:        "./services/inventory/events/cmd/inbox-reconcile",
			reqMods:    []string{"github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/inbox/runner",
				"example.org/acme/services/payments/httpprovider",
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/payments/recover",
				"example.org/acme/services/payments/enqueue",
			},
		},
	})

	assertMigrationPlan(t, filepath.Join(dir, "services", "inventory"), filepath.Join(binDir, "inventory-migrate"), []string{"app", "worker"}, false)
	assertMigrationPlan(t, filepath.Join(dir, "services", "payments"), filepath.Join(binDir, "payments-migrate"), []string{"app", "worker"}, true)

	cluster := pgtest.StartFrom(t, dir)
	for _, tc := range []struct {
		owner   string
		applied string
	}{
		{owner: "inventory", applied: "applied=2"},
		{owner: "payments", applied: "applied=6"},
	} {
		cluster.Prepare(t, tc.owner, "app,worker")
		cfg := cluster.Config(tc.owner + "_migrator")
		migrateBin := filepath.Join(binDir, tc.owner+"-migrate")
		serviceDir := filepath.Join(dir, "services", tc.owner)
		runAdoptedMigrate(t, migrateBin, serviceDir, cfg, tc.applied)
		runAdoptedMigrate(t, migrateBin, serviceDir, cfg, "applied=0")
	}
}
