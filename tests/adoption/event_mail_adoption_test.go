//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
		"endpoint", "regfile", "runtime", "secretfile", "tlsroots", "telemetry", "web", "postgres", "idempotency",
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
	invitationBindings(t, service)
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
		bin := filepath.Join(binDir, tc.name)
		run(t, dir, "go", "build", "-mod=readonly", "-o", bin, tc.pkg)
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

	assertMigrationPlan(t, service, filepath.Join(binDir, "invitations-migrate"), []string{"app", "worker"})
	assertMigrationPlan(t, filepath.Join(service, "events", "mail"), filepath.Join(binDir, "mail-migrate"), []string{"worker"})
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
	if !slices.Equal(plan.Roles, wantRoles) || plan.River == nil || plan.River.Line != "main" || plan.River.Target < 1 {
		t.Fatalf("%s --plan = %s, want roles=%v and main river target", bin, raw, wantRoles)
	}
}
