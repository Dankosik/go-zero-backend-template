//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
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
		"outbox/record",
		"outbox/repair",
		"postgres",
		"recovery",
		"regfile",
		"runtime/correlation",
		"runtime/strict",
		"secretfile",
		"strictyaml",
		"tlsroots",
	}
	for _, rel := range platformNoTests {
		var skip map[string]bool
		if rel == "postgres" {
			skip = map[string]bool{"migrate": true}
		}
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), skip)
	}
	check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", "jobs", "repair"), os.DirFS(filepath.Join(root, "internal", "platform", "jobs", "repair"))))

	for _, rel := range []string{
		"examples/messaging/internal/drafted",
		"examples/messaging/internal/gen/events/orders/v1",
		"examples/messaging/orders/cmd/orders-repair",
		"examples/messaging/orders/internal/obligation",
		"examples/messaging/orders/internal/repaircmd",
	} {
		check(t, os.CopyFS(filepath.Join(dir, rel), os.DirFS(filepath.Join(root, rel))))
	}

	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/pressly/goose/v3", "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{
		"-mod=readonly", "-race", "-count=1",
		"./internal/platform/jobs/repair/...",
	},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/jobs/repair", Test: "TestRetryTxRejectsInvalidInputs"},
	)

	commonExact := []string{
		"example.org/acme/internal/platform/jobs",
		"example.org/acme/internal/platform/runtime",
	}
	verifyAdoptedCommands(t, dir, binDir, []adoptedCommandSpec{
		{
			name:            "orders-repair",
			pkg:             "./examples/messaging/orders/cmd/orders-repair",
			reqMods:         []string{"github.com/riverqueue/river"},
			forbidMods:      []string{"github.com/pressly/goose/v3"},
			forbidPkgs:      []string{"example.org/acme/internal/platform/jobs/migrate"},
			forbidExactPkgs: commonExact,
		},
	})
}
