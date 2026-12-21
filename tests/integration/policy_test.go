//go:build data

package integration_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/probe"
)

func policyFixture(t *testing.T) string {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GITHUB_STEP_SUMMARY", "")
	t.Setenv("REPO_SCRATCH", "")
	dir := t.TempDir()
	for _, file := range []string{"go.mod", "go.sum", "dev/verify.py", "tests/integration/response_test.go"} {
		write(t, dir+"/"+file, read(t, "../../"+file))
	}
	check(t, os.CopyFS(dir+"/internal/probe", os.DirFS("../../internal/probe")))
	write(t, dir+"/dev/policy/data-tests.txt", []byte("TestResponseGuard\n"))
	write(t, dir+"/tests/integration/other_test.go", []byte("package integration_test\nimport \"testing\"\nfunc TestOther(t *testing.T) {}\n"))
	return dir
}

func TestPolicy(t *testing.T) {
	t.Run("required", func(t *testing.T) {
		dir := policyFixture(t)
		test := dir + "/tests/integration/response_test.go"
		for _, diagnostic := range []string{"", "Missing required data tests", "Unexpected skip"} {
			scratch := t.TempDir()
			t.Setenv("REPO_SCRATCH", scratch)
			switch diagnostic {
			case "Missing required data tests":
				check(t, os.Remove(test))
			case "Unexpected skip":
				write(t, test, []byte("package integration_test\nimport \"testing\"\nfunc TestResponseGuard(t *testing.T) { t.SkipNow() }\n"))
			}
			cmd := exec.CommandContext(t.Context(), "python3", "-IB", "dev/verify.py", "test", "data")
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			if diagnostic == "" {
				if err != nil || !bytes.Contains(read(t, scratch+"/data.json"), []byte("TestResponseGuard")) {
					t.Fatal("missing successful named control")
				}
			} else if err == nil || !bytes.Contains(output, []byte(diagnostic)) {
				t.Fatalf("expected rejection %s", diagnostic)
			} else if _, err := os.Lstat(scratch + "/data.json"); !os.IsNotExist(err) {
				t.Fatal("failed test published evidence")
			}
		}
	})
	t.Run("unavailable", func(t *testing.T) {
		cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=readonly", "-count=1", "-tags=data", "-run", "^TestData$", ".")
		cmd.Env = append(cmd.Environ(), "DOCKER_CONFIG="+t.TempDir(), "DOCKER_CONTEXT=missing-data-test-context")
		out, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("--- FAIL: TestData")) || !bytes.Contains(out, []byte("docker context:")) {
			t.Fatal("missing Docker must block the data suite")
		}
	})
	t.Run("marker", func(t *testing.T) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "check.json"), []byte(strings.Repeat(" ", (1<<20)-2)+probe.Marker))
		out, err := exec.CommandContext(t.Context(), "python3", "-IB", "../../dev/evidence.py", "check", dir).CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("sensitive smoke marker in evidence")) || bytes.Contains(out, []byte(probe.Marker)) {
			t.Fatal("release did not reject a marker spanning two input blocks safely")
		}
	})
}
