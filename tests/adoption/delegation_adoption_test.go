//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestDelegationAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, dir+"/"+file, read(t, root+"/"+file))
	}
	for _, pkg := range []string{"endpoint", "regfile", "runtime", "secretfile", "tlsroots", "web", "peer", "postgres", "proc", "idempotency", "identity/bearer", "delegation"} {
		check(t, os.CopyFS(dir+"/internal/platform/"+pkg, os.DirFS(root+"/internal/platform/"+pkg)))
	}
	for _, tree := range []string{
		"invitations/api",
		"invitations/internal/notice",
		"invitations/internal/svc",
		"invitations/migrations",
		"invitations/rpc",
		"booking/api",
		"booking/internal/svc",
		"booking/schema/migrations",
		"booking/rpc",
	} {
		check(t, os.CopyFS(dir+"/services/"+tree, os.DirFS(root+"/examples/"+tree)))
	}
	rewriteProduct(t, dir, pathRewrite{old: "example.com/backend/examples/", new: "example.org/acme/services/"})
	for _, service := range []string{"invitations", "booking"} {
		serviceDir := filepath.Join(dir, "services", service)
		regenerateOpenAPI(t, root, serviceDir)
		regenerateProto(t, filepath.Join(serviceDir, "rpc"), "api/proto", "gen")
	}
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")

	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/invitations/rpc", Test: "TestHandlerAndPortalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/booking/rpc", Test: "TestBookingRPCValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/booking/rpc/portal", Test: "TestBookingPortalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/delegation", Test: "TestNewServerAndExchangerValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/delegation", Test: "TestDelegationEndToEndOverMTLS"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/peer", Test: "TestServerDrainPreservesInFlightAndRefusesNew"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/peer/rpcclient", Test: "TestClientExpiredStageBeforeDispatch"},
	)

	run(t, dir, "go", "build", "-mod=readonly", "./...")
	clientDeps := run(t, dir, "go", "list", "-deps", "./internal/platform/peer/rpcclient")
	for _, forbidden := range []string{"github.com/zeromicro/go-zero", "k8s.io/", "go.etcd.io/etcd/"} {
		if strings.Contains(clientDeps, forbidden) {
			t.Fatalf("peer/rpcclient pulled forbidden dependency %q", forbidden)
		}
	}
	bearerDeps := run(t, dir, "go", "list", "-deps", "./internal/platform/identity/bearer")
	for _, forbidden := range []string{"identity/browser", "internal/platform/delegation", "internal/platform/peer"} {
		if strings.Contains(bearerDeps, forbidden) {
			t.Fatalf("identity/bearer pulled forbidden dependency %q", forbidden)
		}
	}
	deps := run(t, dir, "go", "list", "-deps", "./internal/platform/peer", "./internal/platform/delegation", "./services/invitations/rpc/...", "./services/booking/rpc/...")
	for _, forbidden := range []string{"github.com/zeromicro/go-zero", "k8s.io/client-go", "k8s.io/api/", "k8s.io/apimachinery/", "go.etcd.io/etcd/", "identity/browser", "github.com/riverqueue/", "github.com/nats-io/", "github.com/pressly/goose/", "tests/fixtures"} {
		if strings.Contains(deps, forbidden) {
			t.Fatalf("delegated RPC package pulled forbidden dependency %q", forbidden)
		}
	}
	bookingRPCDeps := run(t, dir, "go", "list", "-deps", "./services/booking/rpc")
	for _, forbidden := range []string{"services/booking/internal/api", "services/booking/rpc/portal"} {
		if strings.Contains(bookingRPCDeps, forbidden) {
			t.Fatalf("booking RPC server pulled HTTP portal dependency %q", forbidden)
		}
	}
}
