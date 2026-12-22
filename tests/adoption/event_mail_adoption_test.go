//go:build integration

package adoption_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInvitationEventMailAdoption(t *testing.T) {
	l := newLab(t)
	platform := []string{
		"endpoint", "runtime", "telemetry", "web", "postgres", "idempotency",
		"identity/bearer", "event", "outbox/record", "outbox/relay",
		"inbox/consume", "inbox/redrive", "jetstream", "jobs", "mail", "recovery", "peer",
	}
	product := []string{
		"cmd", "internal", "migrations",
		"events/cmd", "events/api", "events/contract", "events/producer",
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
	check(t, filepath.WalkDir(l.checkout, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		source := read(t, path)
		if bytes.Contains(source, []byte("example.com/backend")) {
			write(t, path, bytes.ReplaceAll(source, []byte("example.com/backend"), []byte("example.org/acme")))
		}
		return nil
	}))

	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	dir := l.checkout
	t.Chdir(dir)
	service := dir + "/" + productService
	invitationBindings(t, service)
	run(t, service+"/events", "buf", "generate", "api/events")
	run(t, service+"/rpc", "buf", "generate", "api/proto")
	run(t, dir, "go", "mod", "tidy")
	mod := string(read(t, dir+"/go.mod"))
	if strings.Contains(mod, "example.com/backend") || strings.Contains(mod, "replace ") {
		t.Fatal("independent module retained template references")
	}
	run(t, dir, "go", "mod", "verify")
	results := run(t, dir, "go", "test", "-mod=readonly", "-count=1", "-v", "./...")
	if strings.Contains(results, "--- SKIP:") || !strings.Contains(results, "--- PASS: TestDecodeInvitationCreated (") ||
		!strings.Contains(results, "--- PASS: TestPrepareRemoteOutcomes (") {
		t.Fatalf("expected event-mail product unit tests to run without skips:\n%s", results)
	}

	checks := []struct {
		name     string
		pkg      string
		required []string
		forbid   []string
	}{
		{
			name:     "invitations-api",
			pkg:      "./" + productService + "/events/cmd/api",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/peer", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:     "mail-source",
			pkg:      "./" + productService + "/events/cmd/mail-source",
			required: []string{"google.golang.org/grpc", "github.com/jackc/pgx/v5"},
			forbid:   []string{"github.com/pressly/goose/v3", "github.com/nats-io/", "github.com/riverqueue/", "example.org/acme/internal/platform/mail/"},
		},
		{
			name:     "invitations-relay",
			pkg:      "./" + productService + "/events/cmd/worker",
			required: []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/", "example.org/acme/internal/platform/peer"},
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
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/internal/platform/mail/worker", "example.org/acme/internal/platform/mail/resend", "example.org/acme/internal/platform/mail/template", "example.org/acme/internal/platform/peer", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:     "inbox-redrive",
			pkg:      "./" + productService + "/events/mail/cmd/inbox-redrive",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "example.org/acme/internal/platform/mail/resend", "example.org/acme/internal/platform/mail/worker"},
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
		deps := run(t, dir, "go", "list", "-deps", tc.pkg)
		for _, bad := range tc.forbid {
			if strings.Contains(deps, bad) {
				t.Fatalf("%s linked forbidden dependency %s", tc.name, bad)
			}
		}
		bin := l.scratch + "/" + tc.name
		l.compile(t, dir, bin, "build", tc.pkg)
		info := run(t, dir, "go", "version", "-m", bin)
		if strings.Contains(info, "example.com/backend") {
			t.Fatalf("%s retained template module path", tc.name)
		}
		for _, want := range tc.required {
			if !strings.Contains(info, want) {
				t.Fatalf("%s missing expected dependency %s", tc.name, want)
			}
		}
	}
}
