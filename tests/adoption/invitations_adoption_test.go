//go:build integration

package adoption_test

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"

	"example.com/backend/tests/fixtures/adoptiontest"
)

const productService = "examples/invitations"

func adoptInvitations(t *testing.T, profile string) *invitations {
	t.Helper()
	l := newLab(t)
	l.prepareCase(t)
	l.copyInvitations(t, profile)

	dir := l.checkout
	service := filepath.Join(dir, productService)
	invitationBindings(t, l.root, dir, productService)
	if profile == "jobs" {
		run(t, filepath.Join(service, "jobs", "api"), oapiCodegenBin(l.root), "-config", "oapi-codegen.yaml", "openapi.yaml")
	}
	if profile == "events" {
		run(t, filepath.Join(service, "events"), "buf", "generate", "api/events")
	}
	run(t, dir, "go", "mod", "tidy")
	mod := adoptiontest.Product(t, dir)
	hasRiver := slices.ContainsFunc(mod.Require, func(req *modfile.Require) bool {
		return strings.HasPrefix(req.Mod.Path, "github.com/riverqueue/")
	})
	if hasRiver != (profile != "") {
		t.Fatal("unexpected independent product dependencies")
	}
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/internal/handler", Test: "TestInvitations"},
	)

	commands := "./" + filepath.Join(productService, profile, "cmd")
	deps := run(t, dir, "go", "list", "-deps", commands+"/api")
	const jobs = "example.org/acme/internal/platform/jobs"
	const mailPkg = "example.org/acme/internal/platform/mail"
	const mailJob = "example.org/acme/internal/platform/mailjob"
	for dep := range strings.Lines(deps) {
		if name := strings.TrimSpace(dep); strings.HasPrefix(name, jobs) && name != jobs+"/enqueue" {
			t.Fatalf("producer API pulled in %s", name)
		} else if strings.HasPrefix(name, mailPkg) && name != mailPkg+"/enqueue" && name != mailJob {
			t.Fatalf("producer API pulled in %s", name)
		}
	}
	if strings.Contains(deps, jobs+"/enqueue") != (profile != "") ||
		strings.Contains(deps, "example.org/acme/internal/platform/delegation") ||
		strings.Contains(deps, "example.org/acme/internal/platform/peer") {
		t.Fatal("unexpected enqueue or delegation dependencies")
	}
	if strings.Contains(deps, mailPkg+"/enqueue") != (profile == "jobs") || strings.Contains(deps, mailJob) != (profile == "jobs") {
		t.Fatal("unexpected mail enqueue dependencies")
	}
	for _, binary := range []string{"api", "migrate"} {
		path := l.scratch + "/" + binary
		l.compile(t, dir, path, "build", commands+"/"+binary)
		info := adoptiontest.Binary(t, path)
		if info.Has("github.com/riverqueue/") != (profile != "") ||
			info.Has("github.com/nats-io/") ||
			(binary == "migrate" && info.Has("golang.org/x/oauth2")) ||
			info.Has("github.com/pressly/goose/v3") != (binary == "migrate") {
			t.Fatalf("unexpected runtime dependencies for %s", binary)
		}
	}
	i := &invitations{lab: l}
	i.prepareInvitations(t)
	return i
}

func invitationPlatform() []string {
	return []string{
		"endpoint", "regfile", "runtime", "secretfile", "tlsroots", "telemetry", "web",
		"bearerapi", "proc", "pgapi", "postgres", "idempotency", "identity/bearer",
	}
}

func (l *lab) copyInvitations(t *testing.T, profile string) {
	t.Helper()
	platform := invitationPlatform()
	product := []string{"api", "cmd", "internal", "migrations"}
	files := []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", productService + "/migrations.go", productService + "/verify.sql"}
	switch profile {
	case "jobs":
		product = append(product, "jobs")
		platform = append(platform, "jobs", "mail", "mailjob", "worker")
	case "events":
		product = append(product, "events/cmd/api", "events/cmd/migrate", "events/api", "events/contract", "events/producer", "events/migrations")
		platform = append(platform, "event", "outbox/record", "jobs/enqueue", "jobs/migrate")
		files = append(files, productService+"/events/buf.gen.yaml", productService+"/events/migrations.go", productService+"/events/verify.sql")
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
}

func invitationBindings(t *testing.T, root, productDir, serviceRel string) {
	t.Helper()
	service := filepath.Join(productDir, serviceRel)
	write(t, filepath.Join(service, "internal", "svc", "email.go"), []byte(`package svc

import "strings"

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test" &&
		(!strings.Contains(local, "+") || strings.HasSuffix(local, "+invite"))
}
`))
	specFile := filepath.Join(service, "api", "openapi.yaml")
	const emailField = "        email:\n          type: string\n          format: email\n          x-go-type: '*string'"
	original := read(t, specFile)
	if bytes.Count(original, []byte(emailField)) != 1 {
		t.Fatal("expected one email field in the Invitations OpenAPI request")
	}
	updated := bytes.Replace(original, []byte(emailField), []byte(emailField+"\n        source:\n          type: string"), 1)
	write(t, specFile, updated)
	run(t, filepath.Join(service, "api"), oapiCodegenBin(root), "-config", "oapi-codegen.yaml", "openapi.yaml")
}

func oapiCodegenBin(root string) string {
	pinned := filepath.Join(root, ".tools", "bin", "oapi-codegen")
	if info, err := os.Stat(pinned); err == nil && !info.IsDir() {
		return pinned
	}
	return "oapi-codegen"
}
