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
	t.Setenv("CI_PROFILE", "")
	check(t, os.Unsetenv("CI_PROFILE"))
	dir := t.TempDir()
	for _, file := range []string{"dev/policy/mode", "dev/policy/data-tests.txt", "dev/verify.py", "dev/contracts.py", "dev/template_checks.py"} {
		write(t, dir+"/"+file, read(t, "../../"+file))
	}
	return dir
}

func TestPolicy(t *testing.T) {
	t.Run("required", func(t *testing.T) {
		dir := policyFixture(t)
		write(t, dir+"/go.mod", []byte("module example.org/verify\n\ngo 1.27.5\n"))
		write(t, dir+"/dev/policy/data-tests.txt", []byte("TestRequired\n"))
		for _, test := range []struct{ body, diagnostic string }{
			{"func TestRequired(t *testing.T) {}", ""},
			{"func TestGone(t *testing.T) {}", "Missing required data tests"},
			{"func TestRequired(t *testing.T) { t.SkipNow() }", "Unexpected skip"},
		} {
			scratch := t.TempDir()
			t.Setenv("REPO_SCRATCH", scratch)
			write(t, dir+"/tests/integration/check_test.go", []byte("package integration_test\nimport \"testing\"\nfunc TestOther(t *testing.T) {}\n"+test.body+"\n"))
			cmd := exec.CommandContext(t.Context(), "python3", "-IB", "dev/verify.py", "test", "template", "data")
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			if test.diagnostic == "" {
				if err != nil || !bytes.Contains(read(t, scratch+"/data.json"), []byte("TestRequired")) {
					t.Fatal("missing successful named control")
				}
			} else if err == nil || !bytes.Contains(output, []byte(test.diagnostic)) {
				t.Fatalf("expected rejection %s", test.diagnostic)
			} else if _, err := os.Lstat(scratch + "/data.json"); !os.IsNotExist(err) {
				t.Fatal("failed test published evidence")
			}
		}
	})
	t.Run("unavailable", func(t *testing.T) {
		cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=readonly", "-count=1", "-tags=data", "-run", "^TestProducts$/^minimal$", ".")
		cmd.Env = append(cmd.Environ(), "DOCKER_CONFIG="+t.TempDir(), "DOCKER_CONTEXT=missing-data-test-context")
		out, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("--- FAIL: TestProducts/minimal")) || !bytes.Contains(out, []byte("docker context:")) {
			t.Fatal("missing Docker must block the actual product suite")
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
