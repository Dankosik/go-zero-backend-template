package adoptiontest_test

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

func writeModuleFile(t *testing.T, dir, rel, content string) {
	t.Helper()
	path := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyGoTestRealRuns(t *testing.T) {
	t.Run("runGoTestIsolatesAmbientGoEnv", func(t *testing.T) {
		t.Setenv("GOFLAGS", "-invalid-ambient-flag")
		t.Setenv("GOWORK", filepath.Join(t.TempDir(), "missing.work"))
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", "package target\nimport \"testing\"\nfunc TestIsolated(t *testing.T) {}\n")
		adoptiontest.RunGoTest(t, dir, []string{"-count=1", "./..."},
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestIsolated"},
		)
	})

	t.Run("reportsExactSortedExecutedPackagesAndTests", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "notests/a.go", "package notests\nfunc Value() int { return 1 }\n")
		writeModuleFile(t, dir, "beta/b_test.go", "package beta\nimport \"testing\"\nfunc TestBeta(t *testing.T) {}\n")
		writeModuleFile(t, dir, "alpha/a_test.go", `package alpha
import (
	"fmt"
	"os"
	"testing"
)
func TestAlpha(t *testing.T) {
	fmt.Fprintln(os.Stderr, "stderr-diagnostic-not-json")
	t.Run("second", func(t *testing.T) {})
	t.Run("first", func(t *testing.T) {})
}
`)
		got := adoptiontest.RunGoTestResult(t, dir, []string{"-count=1", "./..."},
			adoptiontest.RequiredTest{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
			adoptiontest.RequiredTest{Package: "example.org/check/beta", Test: "TestBeta"},
		)
		wantPkgs := []string{"example.org/check/alpha", "example.org/check/beta"}
		wantTests := []adoptiontest.RequiredTest{
			{Package: "example.org/check/alpha", Test: "TestAlpha"},
			{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
			{Package: "example.org/check/alpha", Test: "TestAlpha/second"},
			{Package: "example.org/check/beta", Test: "TestBeta"},
		}
		if !slices.Equal(got.Packages, wantPkgs) || !slices.Equal(got.Tests, wantTests) {
			t.Fatalf("got (%v, %v), want (%v, %v)", got.Packages, got.Tests, wantPkgs, wantTests)
		}
	})
}

func TestVerifyGoTestStreamFailures(t *testing.T) {
	req := adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestOne"}
	const validTarget = `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"}
`

	for _, tc := range []struct {
		name     string
		stream   string
		stderr   string
		runErr   error
		required []adoptiontest.RequiredTest
		wants    []string
	}{
		{
			name: "rejectsLongerPrefixTestName",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOneExtended"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOneExtended"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"example.org/check/target.TestOne passed 0 times"},
		},
		{
			name: "rejectsLongerPrefixSubtest",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne/child_extra"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne/child_extra"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{{Package: "example.org/check/target", Test: "TestOne/child"}},
			wants:    []string{"example.org/check/target.TestOne/child passed 0 times"},
		},
		{
			name: "rejectsSameTestNameInDifferentPackage",
			stream: `{"Action":"start","Package":"example.org/check/other"}
{"Action":"run","Package":"example.org/check/other","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/other","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/other"}
{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOther"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOther"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"example.org/check/target.TestOne passed 0 times"},
		},
		{
			name: "rejectsSkippedTest",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"run","Package":"example.org/check/target","Test":"TestSkipped"}
{"Action":"skip","Package":"example.org/check/target","Test":"TestSkipped"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"skipped tests"},
		},
		{
			name: "rejectsSkippedSubtest",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne/skippedChild"}
{"Action":"skip","Package":"example.org/check/target","Test":"TestOne/skippedChild"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"TestOne/skippedChild"},
		},
		{
			name: "rejectsBuildFailureAndSurfacesBuildOutput",
			stream: `{"Action":"build-output","ImportPath":"example.org/check/broken","Output":"./a_test.go:3: undefined: undefinedSymbol\n"}
{"Action":"build-fail","ImportPath":"example.org/check/broken"}
{"Action":"start","Package":"example.org/check/broken"}
{"Action":"fail","Package":"example.org/check/broken","FailedBuild":"example.org/check/broken"}
`,
			runErr:   errors.New("exit status 1"),
			required: []adoptiontest.RequiredTest{{Package: "example.org/check/broken", Test: "TestBroken"}},
			wants:    []string{"build failures", "undefinedSymbol"},
		},
		{
			name: "surfacesRuntimeFailureOutput",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"output","Package":"example.org/check/target","Test":"TestOne","Output":"expected-runtime-diagnostic\n"}
{"Action":"fail","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"fail","Package":"example.org/check/target"}
`,
			runErr:   errors.New("exit status 1"),
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"failed tests", "expected-runtime-diagnostic"},
		},
		{
			name: "rejectsEmptySelection",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"output","Package":"example.org/check/target","Output":"testing: warning: no tests to run\n"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			wants: []string{"no tests passed"},
		},
		{
			name: "rejectsTruncatedJSONLine",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"truncated go test JSON output"},
		},
		{
			name: "rejectsUnfinishedRunOrPackageOnTruncatedStream",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"unfinished packages", "unfinished tests"},
		},
		{
			name: "rejectsNonEmptyPackageSkip",
			stream: `{"Action":"start","Package":"example.org/check/other"}
{"Action":"skip","Package":"example.org/check/other"}
` + validTarget,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"skipped packages"},
		},
		{
			name:     "rejectsNonZeroExitAndReportsStderrSeparately",
			stream:   validTarget,
			stderr:   "fatal stderr note\n",
			runErr:   errors.New("exit status 2"),
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"exit status 2", "fatal stderr note"},
		},
		{
			name:     "rejectsMalformedStdout",
			stream:   "not json\n",
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"malformed go test JSON event"},
		},
		{
			name:     "rejectsEmptyOutput",
			stderr:   "go: error",
			runErr:   errors.New("exit status 1"),
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"no go test JSON events"},
		},
		{
			name: "rejectsRunWithoutPackageStart",
			stream: `{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
`,
			wants: []string{"run without package start"},
		},
		{
			name: "rejectsPassWithoutRun",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"pass without run"},
		},
		{
			name: "rejectsDuplicateRequiredPass",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"}
`,
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"passed 2 times, want 1"},
		},
		{
			name: "surfacesPackageFailureOutput",
			stream: `{"Action":"start","Package":"example.org/check/target"}
{"Action":"output","Package":"example.org/check/target","Output":"panic: testmain boom\n"}
{"Action":"fail","Package":"example.org/check/target"}
`,
			runErr:   errors.New("exit status 1"),
			required: []adoptiontest.RequiredTest{req},
			wants:    []string{"testmain boom"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := adoptiontest.VerifyGoTestResult([]byte(tc.stream), []byte(tc.stderr), tc.runErr, tc.required...)
			if err == nil || len(res.Packages) != 0 || len(res.Tests) != 0 {
				t.Fatalf("expected failure with zero result, got res=%+v err=%v", res, err)
			}
			for _, want := range tc.wants {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q missing %q", err.Error(), want)
				}
			}
		})
	}
}

func TestEventVerifierStreamsAndDrains(t *testing.T) {
	stream := `{"Action":"start","Package":"example.org/check/empty"}
{"Action":"output","Package":"example.org/check/empty","Output":"?   \texample.org/check/empty\t[no test files]\n"}
{"Action":"skip","Package":"example.org/check/empty"}
{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"output","Package":"example.org/check/target","Test":"TestOne","Output":"=== RUN   TestOne\n","OutputType":"frame"}
{"Action":"output","Package":"example.org/check/target","Test":"TestOne","Output":"hello log\n"}
{"Action":"pass","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"output","Package":"example.org/check/target","Output":"ok  \texample.org/check/target\t0.01s\n"}
{"Action":"pass","Package":"example.org/check/target"}
`
	var live bytes.Buffer
	v := adoptiontest.NewEventVerifier(&live)
	v.Read(strings.NewReader(stream))
	res, err := v.Verify(nil, nil)
	if err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
	if !slices.Equal(res.EmptyPackages, []string{"example.org/check/empty"}) {
		t.Fatalf("EmptyPackages = %v, want [example.org/check/empty]", res.EmptyPackages)
	}
	if got := live.String(); got != "hello log\nok  \texample.org/check/target\t0.01s\n" {
		t.Fatalf("live output = %q", got)
	}

	r := strings.NewReader("bad-json\n{\"Action\":\"start\",\"Package\":\"p\"}\n")
	bad := adoptiontest.NewEventVerifier(nil)
	bad.Read(r)
	if r.Len() != 0 {
		t.Fatalf("Read did not drain remaining %d bytes after parse error", r.Len())
	}
	if _, err := bad.Verify(nil, nil); err == nil || !strings.Contains(err.Error(), "malformed go test JSON") {
		t.Fatalf("Verify() error = %v, want malformed JSON error", err)
	}
}
