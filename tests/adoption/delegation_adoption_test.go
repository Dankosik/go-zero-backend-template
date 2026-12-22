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

func TestDelegationAdoption(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")

	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, dir+"/"+file, read(t, root+"/"+file))
	}
	for _, pkg := range []string{"endpoint", "runtime", "web", "peer", "postgres", "idempotency", "identity/bearer", "delegation"} {
		check(t, os.CopyFS(dir+"/internal/platform/"+pkg, os.DirFS(root+"/internal/platform/"+pkg)))
	}
	for _, tree := range []string{
		"examples/invitations/internal/svc",
		"examples/invitations/internal/types",
		"examples/invitations/migrations",
		"examples/invitations/rpc",
		"examples/booking/internal/svc",
		"examples/booking/internal/types",
		"examples/booking/migrations",
		"examples/booking/rpc",
	} {
		check(t, os.CopyFS(dir+"/"+tree, os.DirFS(root+"/"+tree)))
	}
	check(t, os.RemoveAll(dir+"/examples/invitations/rpc/gen"))
	check(t, os.RemoveAll(dir+"/examples/booking/rpc/gen"))

	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		src := read(t, path)
		if bytes.Contains(src, []byte("example.com/backend")) {
			write(t, path, bytes.ReplaceAll(src, []byte("example.com/backend"), []byte("example.org/acme")))
		}
		return nil
	}))

	t.Chdir(dir)
	run(t, dir+"/examples/invitations/rpc", "buf", "generate", "api/proto")
	run(t, dir+"/examples/booking/rpc", "buf", "generate", "api/proto")
	run(t, dir, "go", "mod", "tidy")

	mod := string(read(t, dir+"/go.mod"))
	for _, forbidden := range []string{"example.com/backend", "replace ", "github.com/riverqueue/", "github.com/nats-io/"} {
		if strings.Contains(mod, forbidden) {
			t.Fatalf("adopted delegated module pulled unexpected dependency %q", forbidden)
		}
	}
	run(t, dir, "go", "mod", "verify")

	results := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./...")
	if strings.Contains(results, "--- SKIP:") {
		t.Fatalf("unexpected skipped tests in adopted module:\n%s", results)
	}
	for _, required := range []string{"--- PASS: TestHandlerAndPortalValidation (", "--- PASS: TestBookingRPCValidation (", "--- PASS: TestBookingPortalValidation (", "--- PASS: TestNewServerAndExchangerValidation (", "--- PASS: TestDelegationEndToEndOverMTLS ("} {
		if !strings.Contains(results, required) {
			t.Fatalf("missing expected test pass %q in adopted module", required)
		}
	}

	run(t, dir, "go", "build", "-mod=readonly", "./...")
	bearerDeps := run(t, dir, "go", "list", "-deps", "./internal/platform/identity/bearer")
	for _, forbidden := range []string{"identity/browser", "golang.org/x/oauth2", "internal/platform/delegation", "internal/platform/peer"} {
		if strings.Contains(bearerDeps, forbidden) {
			t.Fatalf("identity/bearer pulled forbidden dependency %q", forbidden)
		}
	}
	deps := run(t, dir, "go", "list", "-deps", "./examples/invitations/rpc", "./examples/booking/rpc", "./examples/booking/rpc/portal")
	for _, forbidden := range []string{"identity/browser", "github.com/riverqueue/", "github.com/nats-io/", "github.com/pressly/goose/", "tests/fixtures"} {
		if strings.Contains(deps, forbidden) {
			t.Fatalf("delegated RPC package pulled forbidden dependency %q", forbidden)
		}
	}
	bookingRPCDeps := run(t, dir, "go", "list", "-deps", "./examples/booking/rpc")
	for _, forbidden := range []string{"examples/booking/internal/types", "examples/booking/rpc/portal"} {
		if strings.Contains(bookingRPCDeps, forbidden) {
			t.Fatalf("booking RPC server pulled HTTP portal dependency %q", forbidden)
		}
	}
}
