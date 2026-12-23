package adoptiontest_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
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

func runRawGoTest(t *testing.T, dir string, args ...string) ([]byte, []byte, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", append([]string{"test", "-json"}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOENV=off", "GOFLAGS=", "GOTOOLCHAIN=local")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

func TestVerifyGoTestRealRuns(t *testing.T) {
	t.Run("exactMatchAllowsNoTestFilesAndSeparatesStderr", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "notests/a.go", "package notests\nfunc Value() int { return 1 }\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import (
	"fmt"
	"os"
	"testing"
)
func TestSpecValidation(t *testing.T) {
	fmt.Fprintln(os.Stderr, "stderr-diagnostic-not-json")
	t.Run("child", func(t *testing.T) {})
}
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		if verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation"},
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation/child"},
		); verifyErr != nil {
			t.Fatalf("expected valid run to pass: %v", verifyErr)
		}
	})

	t.Run("rejectsLongerPrefixMatchingTestName", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestSpecValidationExtended(t *testing.T) {}
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "example.org/check/target.TestSpecValidation passed 0 times") {
			t.Fatalf("longer test name falsely satisfied shorter requirement: err=%v", verifyErr)
		}
	})

	t.Run("rejectsSameTestNameInDifferentPackage", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "other/a_test.go", `package other
import "testing"
func TestSpecValidation(t *testing.T) {}
`)
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestOther(t *testing.T) {}
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "example.org/check/target.TestSpecValidation passed 0 times") {
			t.Fatalf("other package test falsely satisfied target requirement: err=%v", verifyErr)
		}
	})

	t.Run("rejectsSkippedTestAndSkippedSubtest", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestSpecValidation(t *testing.T) {}
func TestSkippedCase(t *testing.T) { t.Skip("skipped") }
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "skipped tests") {
			t.Fatalf("skipped test was not rejected: err=%v", verifyErr)
		}

		subDir := t.TempDir()
		writeModuleFile(t, subDir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, subDir, "target/a_test.go", `package target
import "testing"
func TestSpecValidation(t *testing.T) {
	t.Run("skippedChild", func(t *testing.T) { t.Skip("child skipped") })
}
`)
		subOut, subErr, subRunErr := runRawGoTest(t, subDir, "-count=1", "./...")
		subVerifyErr := adoptiontest.VerifyGoTest(subOut, subErr, subRunErr,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation"},
		)
		if subVerifyErr == nil || !strings.Contains(subVerifyErr.Error(), "TestSpecValidation/skippedChild") {
			t.Fatalf("skipped subtest inside passing parent was not rejected: err=%v", subVerifyErr)
		}
	})

	t.Run("rejectsBuildFailureAndSurfacesBuildOutput", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "broken/a_test.go", `package broken
import "testing"
func TestBroken(t *testing.T) { _ = undefinedSymbol }
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/broken", Test: "TestBroken"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "build failures") || !strings.Contains(verifyErr.Error(), "undefinedSymbol") {
			t.Fatalf("build failure was not properly reported: err=%v", verifyErr)
		}
	})

	t.Run("surfacesRuntimeFailureOutput", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestBrokenRuntime(t *testing.T) { t.Fatal("expected-runtime-diagnostic") }
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestBrokenRuntime"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "failed tests") || !strings.Contains(verifyErr.Error(), "expected-runtime-diagnostic") {
			t.Fatalf("runtime failure diagnostic missing: err=%v", verifyErr)
		}
	})

	t.Run("runGoTestIsolatesAmbientGoEnv", func(t *testing.T) {
		t.Setenv("GOFLAGS", "-invalid-ambient-flag")
		t.Setenv("GOWORK", filepath.Join(t.TempDir(), "missing.work"))
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestIsolated(t *testing.T) {}
`)
		adoptiontest.RunGoTest(t, dir, []string{"-count=1", "./..."},
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestIsolated"},
		)
	})

	t.Run("rejectsLongerPrefixSubtestAndEmptySelection", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "target/a_test.go", `package target
import "testing"
func TestSpecValidation(t *testing.T) {
	t.Run("child_extra", func(t *testing.T) {})
}
`)
		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		verifyErr := adoptiontest.VerifyGoTest(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestSpecValidation/child"},
		)
		if verifyErr == nil || !strings.Contains(verifyErr.Error(), "example.org/check/target.TestSpecValidation/child passed 0 times") {
			t.Fatalf("longer subtest name falsely satisfied shorter requirement: err=%v", verifyErr)
		}

		emptyOut, emptyErr, emptyRunErr := runRawGoTest(t, dir, "-count=1", "-run", "^DoesNotMatch$", "./...")
		emptyVerifyErr := adoptiontest.VerifyGoTest(emptyOut, emptyErr, emptyRunErr)
		if emptyVerifyErr == nil || !strings.Contains(emptyVerifyErr.Error(), "no tests passed") {
			t.Fatalf("empty -run selection was not rejected: err=%v", emptyVerifyErr)
		}
	})

	t.Run("reportsExactSortedExecutedPackagesAndTests", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
		writeModuleFile(t, dir, "notests/a.go", "package notests\nfunc Value() int { return 1 }\n")
		writeModuleFile(t, dir, "beta/b_test.go", `package beta
import "testing"
func TestBeta(t *testing.T) {}
`)
		writeModuleFile(t, dir, "alpha/a_test.go", `package alpha
import "testing"
func TestAlpha(t *testing.T) {
	t.Run("second", func(t *testing.T) {})
	t.Run("first", func(t *testing.T) {})
}
`)
		got := adoptiontest.RunGoTestResult(t, dir, []string{"-count=1", "./..."},
			adoptiontest.RequiredTest{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
			adoptiontest.RequiredTest{Package: "example.org/check/beta", Test: "TestBeta"},
		)
		wantPkgs := []string{"example.org/check/alpha", "example.org/check/beta"}
		if !slices.Equal(got.Packages, wantPkgs) {
			t.Fatalf("executed packages = %v, want %v", got.Packages, wantPkgs)
		}
		wantTests := []adoptiontest.RequiredTest{
			{Package: "example.org/check/alpha", Test: "TestAlpha"},
			{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
			{Package: "example.org/check/alpha", Test: "TestAlpha/second"},
			{Package: "example.org/check/beta", Test: "TestBeta"},
		}
		if !slices.Equal(got.Tests, wantTests) {
			t.Fatalf("executed tests = %v, want %v", got.Tests, wantTests)
		}

		stdout, stderr, err := runRawGoTest(t, dir, "-count=1", "./...")
		badRes, badErr := adoptiontest.VerifyGoTestResult(stdout, stderr, err,
			adoptiontest.RequiredTest{Package: "example.org/check/alpha", Test: "TestMissing"},
		)
		if badErr == nil || len(badRes.Packages) != 0 || len(badRes.Tests) != 0 {
			t.Fatalf("failed verification returned non-zero result: res=%+v err=%v", badRes, badErr)
		}
	})
}

func TestVerifyGoTestStreamFailures(t *testing.T) {
	req := adoptiontest.RequiredTest{Package: "example.org/check/target", Test: "TestOne"}

	t.Run("rejectsTruncatedJSONLine", func(t *testing.T) {
		stream := `{"Action":"start","Package":"example.org/check/target"}
{"Action":"run","Package":"example.org/check/target","Test":"TestOne"}
{"Action":"pass","Package":"example.org/check/target"`
		err := adoptiontest.VerifyGoTest([]byte(stream), nil, nil, req)
		if err == nil || !strings.Contains(err.Error(), "truncated go test JSON output") {
			t.Fatalf("truncated line was not rejected: err=%v", err)
		}
	})

	t.Run("rejectsUnfinishedRunOrPackageOnTruncatedStream", func(t *testing.T) {
		stream := "{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n"
		err := adoptiontest.VerifyGoTest([]byte(stream), nil, nil, req)
		if err == nil || !strings.Contains(err.Error(), "unfinished packages") || !strings.Contains(err.Error(), "unfinished tests") {
			t.Fatalf("unfinished stream was not rejected: err=%v", err)
		}
	})

	t.Run("rejectsNonEmptyPackageSkip", func(t *testing.T) {
		stream := "{\"Action\":\"start\",\"Package\":\"example.org/check/other\"}\n" +
			"{\"Action\":\"skip\",\"Package\":\"example.org/check/other\"}\n" +
			"{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\"}\n"
		err := adoptiontest.VerifyGoTest([]byte(stream), nil, nil, req)
		if err == nil || !strings.Contains(err.Error(), "skipped packages") {
			t.Fatalf("non-empty package skip was not rejected: err=%v", err)
		}
	})

	t.Run("rejectsNonZeroExitAndReportsStderrSeparately", func(t *testing.T) {
		stream := "{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\"}\n"
		err := adoptiontest.VerifyGoTest([]byte(stream), []byte("fatal stderr note\n"), errors.New("exit status 2"), req)
		if err == nil || !strings.Contains(err.Error(), "exit status 2") || !strings.Contains(err.Error(), "fatal stderr note") {
			t.Fatalf("non-zero exit or stderr missing from error: err=%v", err)
		}
	})

	t.Run("rejectsMalformedStdoutAndEmptyOutput", func(t *testing.T) {
		if err := adoptiontest.VerifyGoTest([]byte("not json\n"), nil, nil, req); err == nil || !strings.Contains(err.Error(), "malformed go test JSON event") {
			t.Fatalf("malformed JSON was not rejected: err=%v", err)
		}
		if err := adoptiontest.VerifyGoTest(nil, []byte("go: error"), errors.New("exit status 1"), req); err == nil || !strings.Contains(err.Error(), "no go test JSON events") {
			t.Fatalf("empty output was not rejected: err=%v", err)
		}
	})

	t.Run("rejectsPassWithoutRunDuplicatePassAndSurfacesPackageFailureOutput", func(t *testing.T) {
		noStart := "{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n"
		if _, err := adoptiontest.VerifyGoTestResult([]byte(noStart), nil, nil); err == nil || !strings.Contains(err.Error(), "run without package start") {
			t.Fatalf("run without package start was not rejected: err=%v", err)
		}

		noRun := "{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\"}\n"
		if err := adoptiontest.VerifyGoTest([]byte(noRun), nil, nil, req); err == nil || !strings.Contains(err.Error(), "pass without run") {
			t.Fatalf("pass without run was not rejected: err=%v", err)
		}

		dupPass := "{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"run\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\",\"Test\":\"TestOne\"}\n" +
			"{\"Action\":\"pass\",\"Package\":\"example.org/check/target\"}\n"
		if err := adoptiontest.VerifyGoTest([]byte(dupPass), nil, nil, req); err == nil || !strings.Contains(err.Error(), "passed 2 times, want 1") {
			t.Fatalf("duplicate required test pass was not rejected: err=%v", err)
		}

		pkgCrash := "{\"Action\":\"start\",\"Package\":\"example.org/check/target\"}\n" +
			"{\"Action\":\"output\",\"Package\":\"example.org/check/target\",\"Output\":\"panic: testmain boom\\n\"}\n" +
			"{\"Action\":\"fail\",\"Package\":\"example.org/check/target\"}\n"
		if err := adoptiontest.VerifyGoTest([]byte(pkgCrash), nil, errors.New("exit status 1"), req); err == nil || !strings.Contains(err.Error(), "testmain boom") {
			t.Fatalf("package failure output missing: err=%v", err)
		}
	})
}
