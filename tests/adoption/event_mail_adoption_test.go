//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestInvitationEventMailAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()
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
	invitationBindings(t, dir, productService)
	run(t, filepath.Join(service, "events"), "buf", "generate", "api/events")
	run(t, filepath.Join(service, "rpc"), "buf", "generate", "api/proto")
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir)
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/inbox/runner", Test: "TestExecuteReleasesStopAndClassifiesReasons"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/contract", Test: "TestCreatedContract"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/events/repair", Test: "TestRepairConfigAndApproval"},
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
				"example.org/acme/internal/platform/providerhttp",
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
				"example.org/acme/internal/platform/providerhttp",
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
				"example.org/acme/internal/platform/providerhttp",
			},
		},
		{
			name:       "invitations-relay",
			pkg:        "./" + productService + "/events/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/peer",
			},
		},
		{
			name:       "publication-repair",
			pkg:        "./" + productService + "/events/cmd/publication-repair",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/inbox/",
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
				"example.org/acme/internal/platform/recovery",
				"example.org/acme/internal/platform/mail/worker",
				"example.org/acme/internal/platform/mail/resend",
				"example.org/acme/internal/platform/mail/template",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/peer",
				"example.org/acme/internal/platform/delegation",
			},
		},
		{
			name:       "inbox-reconcile",
			pkg:        "./" + productService + "/events/mail/cmd/inbox-reconcile",
			reqMods:    []string{"github.com/nats-io/nats.go", "github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/internal/platform/inbox/runner",
				"example.org/acme/internal/platform/mail/",
				"example.org/acme/internal/platform/providerhttp",
				"example.org/acme/internal/platform/peer",
				"example.org/acme/internal/platform/delegation",
			},
		},
		{
			name:    "inbox-redrive",
			pkg:     "./" + productService + "/events/mail/cmd/inbox-redrive",
			reqMods: []string{"github.com/riverqueue/river"},
			forbidPkgs: []string{
				"github.com/zeromicro/go-zero/core/proc",
				"example.org/acme/internal/platform/inbox/runner",
				"example.org/acme/internal/platform/mail/resend",
				"example.org/acme/internal/platform/mail/worker",
				"example.org/acme/internal/platform/providerhttp",
			},
		},
		{
			name:       "mail-recover",
			pkg:        "./" + productService + "/events/mail/cmd/mail-recover",
			reqMods:    []string{"google.golang.org/grpc", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"github.com/zeromicro/go-zero/core/proc"},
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
}
