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
	l.extension = profile
	l.prepareCase(t)
	l.copyInvitations(t, profile)

	dir := l.checkout
	service := dir + "/" + productService
	invitationBindings(t, service)
	if profile == "events" {
		run(t, service+"/events", "buf", "generate", "api/events")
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
	for dep := range strings.Lines(deps) {
		if name := strings.TrimSpace(dep); strings.HasPrefix(name, jobs) && name != jobs+"/enqueue" {
			t.Fatalf("producer API pulled in %s", name)
		} else if strings.HasPrefix(name, mailPkg) && name != mailPkg+"/enqueue" {
			t.Fatalf("producer API pulled in %s", name)
		}
	}
	if strings.Contains(deps, jobs+"/enqueue") != (profile != "") ||
		strings.Contains(deps, "example.org/acme/internal/platform/delegation") ||
		strings.Contains(deps, "example.org/acme/internal/platform/peer") ||
		strings.Contains(deps, "example.org/acme/internal/platform/providerhttp") {
		t.Fatal("unexpected enqueue or delegation dependencies")
	}
	if strings.Contains(deps, mailPkg+"/enqueue") != (profile == "jobs") {
		t.Fatal("unexpected mail enqueue dependencies")
	}
	for _, binary := range []string{"api", "migrate"} {
		path := l.scratch + "/" + binary
		l.compile(t, dir, path, "build", commands+"/"+binary)
		info := adoptiontest.Binary(t, path)
		if info.Has("github.com/riverqueue/") != (profile != "") ||
			info.Has("github.com/nats-io/") || info.Has("golang.org/x/oauth2") ||
			info.Has("github.com/pressly/goose/v3") != (binary == "migrate") {
			t.Fatalf("unexpected runtime dependencies for %s", binary)
		}
	}
	i := &invitations{lab: l}
	i.prepareInvitations(t)
	return i
}

func (l *lab) copyInvitations(t *testing.T, profile string) {
	t.Helper()
	platform := []string{"endpoint", "regfile", "runtime", "secretfile", "tlsroots", "telemetry", "web", "postgres", "idempotency", "identity/bearer"}
	product := []string{"cmd", "internal", "migrations"}
	files := []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", productService + "/verify.sql", productService + "/invitations.api"}
	switch profile {
	case "jobs":
		product = append(product, "jobs")
		platform = append(platform, "jobs", "mail", "providerhttp", "recovery")
	case "events":
		product = append(product, "events/cmd/api", "events/cmd/migrate", "events/api", "events/contract", "events/producer", "events/migrations")
		platform = append(platform, "event", "outbox/record", "jobs/enqueue", "jobs/migrate")
		files = append(files, productService+"/events/buf.gen.yaml", productService+"/events/verify.sql")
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

func invitationBindings(t *testing.T, service string) {
	t.Helper()
	write(t, service+"/internal/svc/email.go", []byte(`package svc

import "strings"

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test" &&
		(!strings.Contains(local, "+") || strings.HasSuffix(local, "+invite"))
}
`))
	api := service + "/invitations.api"
	const request = "type CreateInvitationRequest {"
	original := read(t, api)
	if bytes.Count(original, []byte(request)) != 1 {
		t.Fatal("expected one creation request in the Invitations contract")
	}
	spec := bytes.Replace(original, []byte(request), []byte(request+"\n    Source *string `json:\"source,optional\"`"), 1)
	write(t, api, spec)
	stage, err := filepath.EvalSymlinks(t.TempDir())
	check(t, err)
	write(t, stage+"/invitations.api", spec)
	parsed, err := modfile.Parse("go.mod", read(t, filepath.Join(service, "..", "..", "go.mod")), nil)
	check(t, err)
	stageMod := &modfile.File{}
	check(t, stageMod.AddModuleStmt(parsed.Module.Mod.Path))
	if parsed.Go != nil {
		check(t, stageMod.AddGoStmt(parsed.Go.Version))
	}
	formatted, err := stageMod.Format()
	check(t, err)
	write(t, filepath.Join(stage, "go.mod"), formatted)
	run(t, stage, "go", "work", "init", ".")
	run(t, stage, "env", "HOME="+stage, "TMPDIR="+stage, "GOWORK="+stage+"/go.work", "goctl", "api", "go", "--api", "invitations.api", "--dir", productService)
	for _, name := range []string{"handler/routes.go", "types/types.go"} {
		write(t, service+"/internal/"+name, read(t, stage+"/"+productService+"/internal/"+name))
	}
}
