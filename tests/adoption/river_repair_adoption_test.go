//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestRiverRepairOneShotAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	platformNoTests := []string{
		"endpoint",
		"event",
		"jetstream",
		"jobs/enqueue",
		"mail/enqueue",
		"mail/resend",
		"mail/template",
		"mail/worker",
		"outbox/record",
		"outbox/repair",
		"postgres",
		"providerhttp",
		"recovery",
		"runtime/correlation",
		"runtime/otelcache",
		"runtime/safelog",
		"runtime/strict",
		"secretfile",
		"tlsroots",
	}
	for _, rel := range platformNoTests {
		var skip map[string]bool
		if rel == "postgres" {
			skip = map[string]bool{"migrate": true}
		}
		copyTreeSkip(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), skip)
	}
	for _, rel := range []string{"jobs/repair", "mail/recover"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", rel), os.DirFS(filepath.Join(root, "internal", "platform", rel))))
	}

	for _, rel := range []string{
		"examples/messaging/internal/drafted",
		"examples/messaging/internal/gen/events/orders/v1",
		"examples/messaging/orders/cmd/orders-repair",
		"examples/messaging/orders/internal/obligation",
		"examples/messaging/orders/internal/repaircmd",
		"examples/invitations/jobs/cmd/mail-recover",
		"examples/invitations/jobs/prepare",
		"examples/payments/cmd/payment-recover",
		"examples/payments/httpprovider",
		"examples/payments/provider",
		"examples/payments/recover",
	} {
		check(t, os.CopyFS(filepath.Join(dir, rel), os.DirFS(filepath.Join(root, rel))))
	}
	for _, rel := range []string{"examples/payments/enqueue", "examples/payments/worker"} {
		copyTreeSkip(t, filepath.Join(root, rel), filepath.Join(dir, rel), nil)
	}
	for _, testFile := range []string{
		"examples/payments/enqueue/enqueue_test.go",
		"examples/payments/worker/worker_test.go",
	} {
		_ = os.Remove(filepath.Join(dir, testFile))
	}

	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/pressly/goose/v3", "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{
		"-mod=readonly", "-race", "-count=1",
		"./internal/platform/jobs/repair/...",
		"./internal/platform/mail/recover/...",
		"./examples/payments/recover/...",
	},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/jobs/repair", Test: "TestRetryTxRejectsInvalidInputs"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/jobs/repair", Test: "TestVerifyPostconditions"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/mail/recover", Test: "TestApprovalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/mail/recover", Test: "TestLoadApprovalSecurityGuards"},
		adoptiontest.RequiredTest{Package: "example.org/acme/examples/payments/recover", Test: "TestApprovalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/examples/payments/recover", Test: "TestLoadApprovalSecurityGuards"},
	)

	cmds := []struct {
		name   string
		pkg    string
		forbid []string
	}{
		{
			name:   "orders-repair",
			pkg:    "./examples/messaging/orders/cmd/orders-repair",
			forbid: []string{"github.com/zeromicro/go-zero/core/proc", "example.org/acme/internal/platform/jobs/migrate", "example.org/acme/internal/platform/providerhttp", "github.com/pressly/goose/v3"},
		},
		{
			name:   "mail-recover",
			pkg:    "./examples/invitations/jobs/cmd/mail-recover",
			forbid: []string{"github.com/zeromicro/go-zero/core/proc", "github.com/nats-io/", "github.com/pressly/goose/v3"},
		},
		{
			name:   "payment-recover",
			pkg:    "./examples/payments/cmd/payment-recover",
			forbid: []string{"github.com/zeromicro/go-zero/core/proc", "github.com/nats-io/", "github.com/pressly/goose/v3"},
		},
	}

	for _, tc := range cmds {
		deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", tc.pkg)))
		deps.Reject(t,
			"example.com/backend",
			"example.com/backend/",
			"example.org/acme/internal/platform/jobs",
			"example.org/acme/internal/platform/runtime",
		)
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
		if !info.Has("github.com/riverqueue/river") {
			t.Fatalf("%s missing github.com/riverqueue/river", tc.name)
		}
		info.Reject(t, "github.com/pressly/goose/v3")
	}
}
