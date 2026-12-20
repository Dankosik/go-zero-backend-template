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

func policyFixture(t *testing.T, paths ...string) string {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GITHUB_STEP_SUMMARY", "")
	t.Setenv("REPO_SCRATCH", "")
	t.Setenv("CI_PROFILE", "")
	check(t, os.Unsetenv("CI_PROFILE"))
	dir := t.TempDir()
	for _, file := range append(paths, "dev/policy/mode", "dev/policy/service-tests.json", "dev/policy/contract-tests.txt",
		"dev/policy/data-tests.txt", "dev/policy/messaging-tests.txt", "dev/verify.py", "dev/contracts.py", "dev/template_checks.py", "dev/product.sh") {
		write(t, dir+"/"+file, read(t, "../../"+file))
	}
	return dir
}

func TestPolicy(t *testing.T) {
	t.Run("selection", func(t *testing.T) {
		const sql = "tests/adoption/testdata/notes/services/notes/migrations/00001_notes.sql"
		const messagingSQL = "tests/adoption/testdata/messaging/services/orders/migrations/00001_drafts.sql"
		const input = "tests/adoption/testdata/notes/services/notes/etc/notes.yaml.tmpl"
		const platform = "internal/platform/web/json.go"
		const cfg = "services/standalone/etc/standalone.yaml"
		const service = "services/standalone/internal/logic/doublelogic.go"
		const profile = "services/standalone/service.profile"
		const postgres = "internal/platform/postgres/pool.go"
		const event = "api/events/demo/events/v1/saved.proto"
		const generation = "dev/templates/buf.gen.yaml.tmpl"
		const rpc = "dev/templates/rpc-smoke.go.tmpl"
		const distribution = "dev/evidence.py"
		dir := policyFixture(t, sql, messagingSQL, input, platform, cfg, service, profile, postgres, generation, rpc, distribution, "README.md", "docs/roadmap.md")
		write(t, dir+"/"+event, []byte("syntax = \"proto3\";\n"))
		run(t, dir, "git", "init", "-b", "test", "-q")
		commit := func() string {
			run(t, dir, "git", "add", "--all")
			run(t, dir, "git", "-c", "user.email=data@example.invalid", "-c", "user.name=Data", "commit", "-qm", "Check selection")
			return run(t, dir, "git", "rev-parse", "HEAD")
		}
		base := commit()
		for _, test := range []struct {
			name, want string
			files      []string
		}{
			{"sql", "data", []string{sql}}, {"platform", "full", []string{platform}}, {"postgres", "full", []string{postgres}},
			{"sqlDocs", "data", []string{sql, "docs/roadmap.md"}}, {"sqlDistribution", "full", []string{sql, "README.md"}},
			{"sqlRuntime", "full", []string{sql, cfg}},
			{"messagingSQL", "full", []string{messagingSQL}}, {"messagingMixed", "full", []string{messagingSQL, service}},
			{"event", "full", []string{event}}, {"generation", "full", []string{generation}}, {"distribution", "full", []string{distribution}},
			{"rpc", "generation", []string{rpc}},
			{"configuration", "full", []string{input}}, {"mixed", "full", []string{sql, service}},
			{"docs", "docs", []string{"docs/roadmap.md"}}, {"readme", "full", []string{"README.md"}},
			{"stateless", "service", []string{service}}, {"listener", "images", []string{cfg}},
			{"attach", "full", []string{cfg}}, {"detach", "full", []string{cfg}},
			{"broker", "full", []string{cfg}}, {"removeBroker", "full", []string{cfg}},
			{"features", "full", []string{profile}}, {"removeFeatures", "full", []string{profile}},
		} {
			for _, file := range test.files {
				contents := read(t, dir+"/"+file)
				switch test.name {
				case "attach":
					contents = append(contents, []byte("\nCache:\n  MaxConns: 2\n")...)
				case "broker":
					contents = append(contents, []byte("\nJetStream:\n  Name: worker\n")...)
				case "features":
					contents = bytes.Replace(contents, []byte("{"), []byte("{\"features\":[\"jobs\"],"), 1)
				case "detach", "removeBroker", "removeFeatures":
					contents = read(t, "../../"+file)
				default:
					contents = append(contents, '\n')
				}
				write(t, dir+"/"+file, contents)
			}
			end := commit()
			dest := t.TempDir()
			run(t, dir, "python3", "-IB", "dev/verify.py", "inputs", dest, "change", base)
			if got := run(t, dir, "python3", "-IB", "dev/verify.py", "profile", dest); got != test.want {
				t.Fatalf("%s chose %s instead of %s", test.name, got, test.want)
			}
			switch test.name {
			case "attach", "detach", "broker", "removeBroker", "features", "removeFeatures":
				base = end
				continue
			}
			run(t, dir, append([]string{"git", "restore", "--source", base, "--"}, test.files...)...)
			base = commit()
		}
	})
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
