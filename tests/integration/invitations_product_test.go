//go:build data

package integration_test

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const productService = "services/invitations"

func (l *lab) copyInvitations(t *testing.T) {
	t.Helper()
	imports := strings.NewReplacer(
		"example.com/backend/tests/adoption/invitations/", "example.org/team/services/invitations/",
		"example.com/backend/", "example.org/team/",
	)
	for _, pattern := range []string{
		"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql",
		"dev/migrations.py", "dev/migrate/main.go", "dev/migrate/main_test.go",
		"dev/migrate/manifest.go", "dev/migrate/history.go", "dev/internal/profile/profile.go",
		"internal/platform/endpoint/*.go", "internal/platform/local/*.go", "internal/platform/web/*.go",
		"internal/platform/idempotency/*.go", "internal/platform/postgres/*.go",
		"tests/adoption/invitations/internal/app/*.go", "tests/adoption/invitations/internal/types/*.go",
		"tests/adoption/invitations/internal/handler/invitations.go", "tests/adoption/invitations/internal/handler/routes.go",
		"tests/adoption/invitations/internal/handler/operation_test.go",
		"tests/adoption/invitations/internal/svc/servicecontext.go", "tests/adoption/invitations/internal/svc/diagnostics.go",
		"tests/adoption/invitations/internal/svc/postgres*.go", "tests/adoption/invitations/internal/svc/policy*.go",
		"tests/adoption/invitations/testdata/fixture/*",
		"tests/adoption/invitations/migrations/*.sql", "tests/adoption/invitations/verify.sql",
	} {
		files, err := filepath.Glob(l.root + "/" + pattern)
		if err != nil || len(files) == 0 {
			t.Fatalf("missing product input %s", pattern)
		}
		for _, file := range files {
			dst := strings.TrimPrefix(file, l.root+"/")
			dst = strings.Replace(dst, "tests/adoption/invitations/", productService+"/", 1)
			data := read(t, file)
			if strings.HasSuffix(file, ".go") {
				data = []byte(imports.Replace(string(data)))
			}
			write(t, l.checkout+"/"+dst, data)
		}
	}
	handler := l.checkout + "/" + productService + "/internal/handler/invitations.go"
	source := string(read(t, handler))
	if strings.Count(source, "addr.Address == email") != 1 {
		t.Fatal("expected the original email rule")
	}
	source = strings.Replace(source, `"net/mail"`, "\"net/mail\"\n\t\"strings\"", 1)
	source = strings.Replace(source, "addr.Address == email", `addr.Address == email && !strings.Contains(addr.Address, "+")`, 1)
	write(t, handler, []byte(source))
	write(t, l.checkout+"/.gitignore", []byte("/.tools/\n"))
	write(t, l.checkout+"/Dockerfile", read(t, l.root+"/tests/adoption/testdata/messaging/Dockerfile"))
}

func (l *lab) invitationRelease(t *testing.T) delivery {
	t.Helper()
	l.copyInvitations(t)
	dir := l.checkout
	run(t, dir, "go", "mod", "edit", "-module=example.org/team")
	run(t, dir, "go", "mod", "tidy")
	mod := string(read(t, dir+"/go.mod"))
	for _, unwanted := range []string{"example.com/backend", "replace ", "github.com/riverqueue/"} {
		if strings.Contains(mod, unwanted) {
			t.Fatal("independent product retained an unrelated module or replacement")
		}
	}
	run(t, dir, "go", "mod", "verify")
	run(t, dir, "go", "test", "-mod=readonly", "-count=1", "./...", "./"+productService+"/testdata/fixture")
	run(t, dir, "git", "init", "-q", "-b", "main")
	revision := l.commit(t)
	run(t, dir, "python3", "-IB", "dev/migrations.py", "check", "")

	bin := l.scratch + "/bin"
	l.compile(t, dir, bin+"/api", "build", "./"+productService+"/testdata/fixture")
	tag := "invitations-" + strings.ToLower(rand.Text())
	iid := l.scratch + "/image-id"
	docker(t, "buildx", "build", "--load", "--provenance=false", "--build-context", "runtime=docker-image://"+l.runtime,
		"--label", "org.opencontainers.image.revision="+revision+"-local", "--build-arg", "COMMAND=api",
		"--file", dir+"/Dockerfile", "--iidfile", iid, "--tag", tag, bin)
	built := strings.TrimSpace(string(read(t, iid)))
	l.app = docker(t, "image", "inspect", "--format", "{{.Id}}", tag)
	if l.app != built {
		t.Fatal("Invitations image tag differs from the built ID")
	}
	t.Cleanup(func() {
		got, err := exec.Command("docker", "image", "inspect", "--format", "{{.Id}}", tag).Output()
		if err != nil || strings.TrimSpace(string(got)) != built || exec.Command("docker", "image", "rm", tag).Run() != nil {
			t.Error("could not retire owned Invitations image tag")
		}
	})
	d := delivery{path: l.scratch + "/release", revision: revision, image: l.manifest(t, revision), runtime: l.migrationRuntime(t)}
	d.hash = run(t, dir, "python3", "-IB", "dev/migrations.py", "package-product", "invitations/api", "app", revision, d.image, d.path)
	if d.hash != fmt.Sprintf("sha256:%x", sha256.Sum256(read(t, d.path+"/manifest.json"))) {
		t.Fatal("unexpected manifest identity")
	}
	for _, binary := range []string{bin + "/api", d.path + "/migrate"} {
		info := run(t, dir, "go", "version", "-m", binary)
		if strings.Contains(info, "github.com/riverqueue/") || strings.Contains(info, "example.com/backend") ||
			strings.Contains(info, "github.com/pressly/goose/v3") != (binary == d.path+"/migrate") {
			t.Fatalf("unexpected runtime dependencies for %s", filepath.Base(binary))
		}
	}
	t.Logf("product=%s api=linux/%s sha256:%x local=%s image=%s migrate=linux/amd64 sha256:%x manifest=%s",
		revision, l.arch, sha256.Sum256(read(t, bin+"/api")), l.app, d.image, sha256.Sum256(read(t, d.path+"/migrate")), d.hash)
	return d
}
