package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestParseCLI(t *testing.T) {
	shard, args, err := parseCLI([]string{"--", "go", "test", "-race", "./..."})
	if err != nil || shard != "" || !slices.Equal(args, []string{"-race", "./..."}) {
		t.Fatalf("parseCLI default = (%q, %v, %v)", shard, args, err)
	}
	shard, args, err = parseCLI([]string{"--shard", "adoption-0/5", "--", "go", "test", "-tags=integration"})
	if err != nil || shard != "adoption-0/5" || !slices.Equal(args, []string{"-tags=integration"}) {
		t.Fatalf("parseCLI shard = (%q, %v, %v)", shard, args, err)
	}
	for _, bad := range [][]string{
		nil,
		{"--shard", "", "--", "go", "test"},
		{"go", "test", "./..."},
		{"--", "go", "build", "./..."},
	} {
		if _, _, err := parseCLI(bad); err == nil {
			t.Fatalf("parseCLI(%v) unexpectedly succeeded", bad)
		}
	}
}

func TestFinalizeVerification(t *testing.T) {
	const mod = "example.com/backend"

	t.Run("passesWithRequiredPackagesAndTests", func(t *testing.T) {
		stream := `{"Action":"start","Package":"example.com/backend/internal/platform/jobs/jobstest"}
{"Action":"output","Package":"example.com/backend/internal/platform/jobs/jobstest","Output":"?   \texample.com/backend/internal/platform/jobs/jobstest\t[no test files]\n"}
{"Action":"skip","Package":"example.com/backend/internal/platform/jobs/jobstest"}
{"Action":"start","Package":"example.com/backend/internal/platform/web"}
{"Action":"run","Package":"example.com/backend/internal/platform/web","Test":"TestServe"}
{"Action":"output","Package":"example.com/backend/internal/platform/web","Test":"TestServe","Output":"=== RUN   TestServe\n","OutputType":"frame"}
{"Action":"output","Package":"example.com/backend/internal/platform/web","Test":"TestServe","Output":"ok detail\n"}
{"Action":"pass","Package":"example.com/backend/internal/platform/web","Test":"TestServe"}
{"Action":"pass","Package":"example.com/backend/internal/platform/web"}
`
		var live bytes.Buffer
		v := adoptiontest.NewEventVerifier(&live)
		v.Read(strings.NewReader(stream))
		res, err := finalizeVerification(
			v, nil, nil, mod,
			[]string{"internal/platform/web"},
			[]adoptiontest.RequiredTest{{Package: mod + "/internal/platform/web", Test: "TestServe"}},
		)
		if err != nil {
			t.Fatalf("finalizeVerification() error = %v", err)
		}
		if len(res.Tests) != 1 || len(res.EmptyPackages) != 1 {
			t.Fatalf("got tests=%v empty=%v", res.Tests, res.EmptyPackages)
		}
		if got := live.String(); got != "ok detail\n" {
			t.Fatalf("live output = %q, want %q", got, "ok detail\n")
		}
	})

	for _, tc := range []struct {
		name     string
		stream   string
		runErr   error
		reqPkgs  []string
		reqTests []adoptiontest.RequiredTest
		want     string
	}{
		{
			name: "skipped_test_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestSkipped"}
{"Action":"skip","Package":"example.com/backend/dev","Test":"TestSkipped"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			want: "skipped tests",
		},
		{
			name: "unfinished_test_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestHung"}
`,
			want: "unfinished tests",
		},
		{
			name: "missing_required_package_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			reqPkgs: []string{"dev", "tests/contract"},
			want:    "missing required packages: [tests/contract]",
		},
		{
			name: "empty_required_package_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
{"Action":"start","Package":"example.com/backend/tests/contract"}
{"Action":"output","Package":"example.com/backend/tests/contract","Output":"?   \texample.com/backend/tests/contract\t[no test files]\n"}
{"Action":"skip","Package":"example.com/backend/tests/contract"}
`,
			reqPkgs: []string{"dev", "tests/contract"},
			want:    "missing required packages: [tests/contract]",
		},
		{
			name: "missing_required_test_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			reqTests: []adoptiontest.RequiredTest{{Package: mod + "/dev", Test: "TestMissing"}},
			want:     "passed 0 times, want 1",
		},
		{
			name: "fail_without_start_or_run_does_not_panic",
			stream: `{"Action":"build-fail","ImportPath":"example.com/backend/dev"}
{"Action":"fail","Package":"example.com/backend/dev","FailedBuild":"example.com/backend/dev"}
{"Action":"fail","Package":"example.com/backend/dev","Test":"TestOrphan"}
{"Action":"fail","Package":"example.com/backend/dev","Test":"TestOrphan"}
`,
			runErr: errors.New("exit status 1"),
			want:   "failed tests",
		},
		{
			name: "duplicate_pass_without_run_does_not_panic",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			want: "pass without run",
		},
		{
			name: "duplicate_skip_without_run_does_not_panic",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"skip","Package":"example.com/backend/dev","Test":"TestGhost"}
{"Action":"skip","Package":"example.com/backend/dev","Test":"TestGhost"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			want: "skipped tests",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := adoptiontest.NewEventVerifier(nil)
			v.Read(strings.NewReader(tc.stream))
			_, err := finalizeVerification(v, nil, tc.runErr, mod, tc.reqPkgs, tc.reqTests)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("finalizeVerification() error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestExtractTestFuncs(t *testing.T) {
	dir := t.TempDir()
	src := `package sample

import "testing"

func TestMain(m *testing.M) {}
func TestAlpha(t *testing.T) {}
func Test_Beta(*testing.T) {}
func Test(t *testing.T) {}
func Testlower(t *testing.T) {}
func TestWithReturn(t *testing.T) error { return nil }
func TestNoParams() {}
func TestGroupedParams(first, second *testing.T) {}
func TestMultipleParams(first *testing.T, other bool) {}
func TestWrongParam(t *testing.B) {}
type holder struct{}
func (holder) TestMethod(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(dir, "sample_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := extractTestFuncs(dir, []string{"sample_test.go"})
	if err != nil {
		t.Fatalf("extractTestFuncs() error = %v", err)
	}
	want := []string{"Test", "TestAlpha", "Test_Beta"}
	if !slices.Equal(got, want) {
		t.Fatalf("extractTestFuncs() = %v, want %v", got, want)
	}
}

func TestResolveShard(t *testing.T) {
	const mod = "example.com/backend"
	integPkgs := []string{
		"examples/booking/integration",
		"examples/browser-confirm/integration",
		"examples/inventory/integration",
		"examples/invitations/integration",
		"examples/messaging/audit/integration/consumer",
		"examples/messaging/integration",
		"examples/messaging/orders/integration/handler",
		"examples/messaging/projection/integration",
		"examples/payments/integration",
		"tests/adoption",
		"tests/authentication",
		"tests/e2e",
		"tests/integration/jetstream",
		"tests/resilience",
	}
	adoptionTests := []string{"TestA", "TestB", "TestC", "TestD", "TestInvitationObligations"}
	var listed []string
	listTests := func(pkg string) ([]string, error) {
		listed = append(listed, pkg)
		if pkg == "tests/adoption" {
			return adoptionTests, nil
		}
		return []string{"TestA", "TestInvitationEventMailDelivery"}, nil
	}

	var covered []string
	for _, name := range []string{"adoption-0/4", "adoption-1/4", "adoption-2/4", "adoption-3/4"} {
		plan, err := resolveShard(name, mod, integPkgs, listTests)
		if err != nil {
			t.Fatalf("resolveShard(%q) error = %v", name, err)
		}
		if !slices.Equal(plan.requiredPackages, []string{"tests/adoption"}) {
			t.Fatalf("shard %q requiredPackages = %v", name, plan.requiredPackages)
		}
		if len(plan.testArgs) == 0 || plan.testArgs[0] != "-parallel=1" {
			t.Fatalf("shard %q testArgs = %v, want -parallel=1", name, plan.testArgs)
		}
		if name == "adoption-0/4" && !slices.Equal(plan.testArgs, []string{"-parallel=1", "-run", "^(TestInvitationObligations)$", "./tests/adoption"}) {
			t.Fatalf("shard %q testArgs = %v, want the heaviest test alone", name, plan.testArgs)
		}
		for _, req := range plan.requiredTests {
			covered = append(covered, req.Test)
		}
	}
	slices.Sort(covered)
	if !slices.Equal(covered, adoptionTests) {
		t.Fatalf("sharded adoption tests = %v, want %v", covered, adoptionTests)
	}

	inv0, err := resolveShard("examples-invitations-0/2", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(inv0.testArgs, []string{"-parallel=2", "-run", "^(TestInvitationEventMailDelivery)$", "./examples/invitations/integration"}) {
		t.Fatalf("examples-invitations-0/2 = (%+v, %v)", inv0, err)
	}

	listed = nil
	invitations, err := resolveShard("examples-invitations", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(invitations.testArgs, []string{"-parallel=2", "./examples/invitations/integration"}) {
		t.Fatalf("examples-invitations = (%+v, %v)", invitations, err)
	}

	other, err := resolveShard("examples-other", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(other.testArgs, []string{"-p=1", "-parallel=1", "./examples/booking/integration", "./examples/inventory/integration"}) {
		t.Fatalf("examples-other = (%+v, %v)", other, err)
	}

	payments, err := resolveShard("examples-payments", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(payments.requiredPackages, []string{"examples/browser-confirm/integration", "examples/payments/integration"}) {
		t.Fatalf("examples-payments = (%+v, %v)", payments, err)
	}

	platform, err := resolveShard("tests-and-platform", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(platform.requiredPackages, []string{"tests/authentication", "tests/integration/jetstream"}) {
		t.Fatalf("tests-and-platform = (%+v, %v)", platform, err)
	}
	if len(listed) != 0 {
		t.Fatalf("package shards listed individual tests in %v", listed)
	}

	for _, bad := range []string{"adoption-4/4", "adoption--1/2", "adoption-0/0", "adoption-5/6", "unknown-shard"} {
		if _, err := resolveShard(bad, mod, integPkgs, listTests); err == nil {
			t.Fatalf("resolveShard(%q) unexpectedly succeeded", bad)
		}
	}
	if _, err := resolveShard("examples-payments", mod, nil, listTests); err == nil {
		t.Fatal("empty package shard unexpectedly succeeded")
	}
}

func TestRequiredPackagesForArgs(t *testing.T) {
	const mod = "example.com/backend"
	base := map[string]listedPkg{
		mod + "/internal/platform/web":           {ImportPath: mod + "/internal/platform/web", TestGoFiles: []string{"web_test.go"}},
		mod + "/internal/platform/peer/peertest": {ImportPath: mod + "/internal/platform/peer/peertest"},
		mod + "/internal/platform/jobs/jobstest": {ImportPath: mod + "/internal/platform/jobs/jobstest", XTestGoFiles: []string{"jobstest_test.go"}},
		mod + "/dev/checkboundaries":             {ImportPath: mod + "/dev/checkboundaries", TestGoFiles: []string{"main_test.go"}},
		mod + "/dev/checknoskip":                 {ImportPath: mod + "/dev/checknoskip", TestGoFiles: []string{"main_test.go"}},
	}

	unit := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, mod, base)
	wantUnit := []string{
		"dev/checkboundaries",
		"dev/checknoskip",
		"examples/invitations/internal/svc",
		"internal/platform/jobs/jobstest",
		"internal/platform/web",
		"tests/contract",
	}
	if !slices.Equal(unit, wantUnit) {
		t.Fatalf("unit required = %v, want %v", unit, wantUnit)
	}

	integ := requiredPackagesForArgs([]string{"-tags=integration", "./..."}, mod, base)
	for _, extra := range []string{"tests/adoption", "tests/authentication", "tests/e2e", "tests/integration/jetstream"} {
		if !slices.Contains(integ, extra) {
			t.Fatalf("integration required %v missing %q", integ, extra)
		}
	}

	kc := requiredPackagesForArgs([]string{"-tags", "keycloak", "./tests/authentication/keycloak"}, mod, base)
	if !slices.Equal(kc, []string{"tests/authentication/keycloak"}) {
		t.Fatalf("keycloak required = %v", kc)
	}
}

func TestBalanceTestShards(t *testing.T) {
	tests := []string{"TestHeavyA", "TestHeavyB", "TestLight1", "TestLight2", "TestLight3"}
	weights := map[string]int{"TestHeavyA": 4, "TestHeavyB": 4}
	buckets := balanceTestShards(tests, weights, 2)
	if !slices.Equal(buckets[0], []string{"TestHeavyA", "TestLight1", "TestLight3"}) ||
		!slices.Equal(buckets[1], []string{"TestHeavyB", "TestLight2"}) {
		t.Fatalf("unexpected balanced buckets: %v", buckets)
	}
}
