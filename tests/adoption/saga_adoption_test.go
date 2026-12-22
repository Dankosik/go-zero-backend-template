//go:build integration

package adoption_test

import (
	"bufio"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestInventoryPaymentsSagaAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	platformDirs := []string{
		"endpoint", "event", "idempotency", "inbox/consume", "inbox/reconcile", "inbox/redrive",
		"jetstream", "jobs", "outbox/record", "outbox/relay", "postgres", "recovery",
		"runtime", "telemetry", "web",
	}
	for _, rel := range platformDirs {
		copyTreeSkip(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), nil)
	}
	copyTreeSkip(t, filepath.Join(root, "examples", "inventory"), filepath.Join(dir, "services", "inventory"), map[string]bool{
		"integration": true,
	})
	copyTreeSkip(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
		"integration": true,
	})
	check(t, os.RemoveAll(filepath.Join(dir, "services", "payments", "events", "gen")))

	rewriteProduct(t, dir,
		"example.com/backend/examples/inventory", "example.org/acme/services/inventory",
		"example.com/backend/examples/payments", "example.org/acme/services/payments",
	)

	run(t, filepath.Join(dir, "services", "payments", "events"), "buf", "generate", "api/events")
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	testJSON := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-json", "./services/...")
	assertAdoptedTestEvents(t, testJSON, map[string][]string{
		"example.org/acme/services/inventory/internal/stock": {
			"TestValidReasonRejectsTimeoutAndWrongOutcome",
		},
		"example.org/acme/services/payments/events/outcome": {
			"TestEncodeRoundTrip",
			"TestEncodeRejectsInvalidOutcomes",
		},
		"example.org/acme/services/inventory/events/subscriber": {
			"TestDecodeAcceptsValidOutcomes",
			"TestDecodeRejectsInvalidPayloadsAndEnvelopes",
			"TestConstructorsAndAuthorizerFailClosed",
		},
		"example.org/acme/services/payments/events/cmd/worker": {
			"TestWorkerConfigLoadsExampleYAML",
		},
		"example.org/acme/services/payments/events/worker": {
			"TestRelayConfigLoadsExampleYAML",
			"TestRelayRunFailClosed",
		},
		"example.org/acme/services/inventory/events/cmd/subscriber": {
			"TestSubscriberConfigLoadsExampleYAML",
			"TestExecuteReleasesStopOnConfigAndStartupErrors",
			"TestRunRejectsInvalidConfig",
		},
	})

	checks := []struct {
		name     string
		pkg      string
		required []string
		forbid   []string
	}{
		{
			name:     "payments-api",
			pkg:      "./services/payments/cmd/api",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-worker",
			pkg:      "./services/payments/events/cmd/worker",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-relay",
			pkg:      "./services/payments/events/cmd/relay",
			required: []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/pressly/goose/v3", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/recover", "example.org/acme/services/inventory"},
		},
		{
			name:     "payment-recover",
			pkg:      "./services/payments/events/cmd/payment-recover",
			required: []string{"github.com/riverqueue/river"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/nats-io/", "github.com/pressly/goose/v3", "example.org/acme/services/inventory"},
		},
		{
			name:     "payments-migrate",
			pkg:      "./services/payments/events/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbid:   []string{"github.com/nats-io/", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/inventory"},
		},
		{
			name:     "inventory-migrate",
			pkg:      "./services/inventory/events/cmd/migrate",
			required: []string{"github.com/pressly/goose/v3"},
			forbid:   []string{"github.com/riverqueue/", "github.com/nats-io/", "example.org/acme/services/payments"},
		},
		{
			name:     "inventory-subscriber",
			pkg:      "./services/inventory/events/cmd/subscriber",
			required: []string{"github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/payments/enqueue"},
		},
		{
			name:     "inventory-inbox-redrive",
			pkg:      "./services/inventory/events/cmd/inbox-redrive",
			required: []string{"github.com/jackc/pgx/v5"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/services/payments/httpprovider", "example.org/acme/services/payments/worker", "example.org/acme/services/payments/recover", "example.org/acme/services/payments/enqueue"},
		},
		{
			name:     "inventory-inbox-reconcile",
			pkg:      "./services/inventory/events/cmd/inbox-reconcile",
			required: []string{"github.com/nats-io/nats.go"},
			forbid:   []string{"github.com/zeromicro/go-zero/core/proc", "github.com/riverqueue/", "github.com/pressly/goose/v3", "example.org/acme/services/payments/httpprovider"},
		},
	}

	for _, tc := range checks {
		deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", tc.pkg)))
		deps.Reject(t, append([]string{"example.com/backend", "example.com/backend/"}, tc.forbid...)...)
		outBin := filepath.Join(binDir, tc.name)
		run(t, dir, "go", "build", "-mod=readonly", "-o", outBin, tc.pkg)
		info := adoptiontest.Binary(t, outBin)
		for _, req := range tc.required {
			if !info.Has(req) {
				t.Fatalf("%s missing required module %s", tc.name, req)
			}
		}
		for _, bad := range tc.forbid {
			if !strings.HasPrefix(bad, "example.org/") {
				info.Reject(t, bad)
			}
		}
	}
	invPlan := strings.TrimSpace(run(t, filepath.Join(dir, "services", "inventory"), filepath.Join(binDir, "inventory-migrate"), "--plan"))
	if invPlan != `{"roles":["app","worker"]}` {
		t.Fatalf("unexpected inventory-migrate --plan output: %s", invPlan)
	}
	var payPlan struct {
		Roles []string `json:"roles"`
		River *struct {
			Line   string `json:"line"`
			Target int    `json:"target"`
		} `json:"river"`
	}
	payPlanRaw := strings.TrimSpace(run(t, filepath.Join(dir, "services", "payments"), filepath.Join(binDir, "payments-migrate"), "--plan"))
	if err := json.Unmarshal([]byte(payPlanRaw), &payPlan); err != nil ||
		len(payPlan.Roles) != 2 || payPlan.Roles[0] != "app" || payPlan.Roles[1] != "worker" ||
		payPlan.River == nil || payPlan.River.Line != "main" || payPlan.River.Target < 1 {
		t.Fatalf("unexpected payments-migrate --plan output: %s (err=%v)", payPlanRaw, err)
	}
}

func assertAdoptedTestEvents(t *testing.T, rawJSON string, required map[string][]string) {
	t.Helper()
	type testEvent struct {
		Action  string `json:"Action"`
		Package string `json:"Package"`
		Test    string `json:"Test"`
		Output  string `json:"Output"`
	}
	actions := make(map[string]map[string][]string)
	empty := make(map[string]bool)
	scanner := bufio.NewScanner(strings.NewReader(rawJSON))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev testEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("parse test event %q: %v", line, err)
		}
		if ev.Action == "output" && ev.Test == "" && strings.HasSuffix(ev.Output, "\t"+ev.Package+"\t[no test files]\n") {
			empty[ev.Package] = true
		}
		if ev.Action == "skip" && (ev.Test != "" || !empty[ev.Package]) {
			t.Fatalf("unexpected skipped test in adopted saga module: pkg=%s test=%s", ev.Package, ev.Test)
		}
		if ev.Action == "fail" {
			t.Fatalf("unexpected failed test in adopted saga module: pkg=%s test=%s", ev.Package, ev.Test)
		}
		if ev.Test == "" {
			continue
		}
		if ev.Action == "run" || ev.Action == "pass" {
			if actions[ev.Package] == nil {
				actions[ev.Package] = make(map[string][]string)
			}
			actions[ev.Package][ev.Test] = append(actions[ev.Package][ev.Test], ev.Action)
		}
	}
	check(t, scanner.Err())
	for pkg, tests := range required {
		gotPkg := actions[pkg]
		for _, name := range tests {
			seq := gotPkg[name]
			if len(seq) != 2 || seq[0] != "run" || seq[1] != "pass" {
				t.Fatalf("adopted test %s.%s actions=%v, want [run pass]", pkg, name, seq)
			}
		}
	}
}

func copyTreeSkip(t *testing.T, src, dst string, skipDirs map[string]bool) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDirs != nil && skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o750)
		}
		if strings.HasSuffix(d.Name(), "_test.go") && strings.Contains(src, filepath.Join("internal", "platform")) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
	check(t, err)
}
