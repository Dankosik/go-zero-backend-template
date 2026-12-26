package contract_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

func TestStandaloneCommand(t *testing.T) {
	bin := build(t, "standalone")
	dir := t.TempDir()
	defaultFile := filepath.Join(dir, "examples", "standalone", "etc", "standalone.yaml")
	if err := os.MkdirAll(filepath.Dir(defaultFile), 0o700); err != nil {
		t.Fatal(err)
	}
	addr := address(t)
	if err := os.WriteFile(defaultFile, configYAML("local", addr, ""), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := probe.ProcessConfig{Dir: dir, Env: []string{}}
	p := startProcess(t, cfg, bin)
	checkStandaloneHTTP(t, addr, 4096)

	override := filepath.Join(dir, "override.yaml")
	customAddr := address(t)
	custom := "Profile: local\nListenOn: " + customAddr + "\nTimeoutMillis: 1000\nMaxBytes: 256\nMaxConcurrent: 1\n"
	if err := os.WriteFile(override, []byte(custom), 0o600); err != nil {
		t.Fatal(err)
	}
	other := startProcess(t, cfg, bin, "-f", override)
	checkStandaloneHTTP(t, customAddr, 256)

	invalid := filepath.Join(dir, marker+".yaml")
	if err := os.WriteFile(invalid, []byte(custom+marker+": private\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"invalidConfig", []string{"-f", invalid}},
		{"duplicate", []string{"-f", marker, "-f", defaultFile}},
		{"positional", []string{marker}},
		{"unknown", []string{"-" + marker}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, tc.args...)
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			exitErr, ok := errors.AsType[*exec.ExitError](err)
			logs := string(output)
			if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 || !strings.Contains(logs, "standalone failed to start or close") ||
				strings.Contains(logs, marker) || strings.Contains(logs, addr) || strings.Contains(logs, customAddr) {
				t.Fatalf("expected a safe configuration refusal with exit status 1, got %v %q", err, logs)
			}
		})
	}
	p.signal(t)
	other.signal(t)
	p.wait(t)
	other.wait(t)
}

func checkStandaloneHTTP(t *testing.T, addr string, maxBytes int) {
	t.Helper()
	awaitReady(t, addr, 200)
	const input = `{"value":5}`
	full := input + strings.Repeat(" ", maxBytes-len(input))
	send(request(t, addr, "POST", "/v1/double", full)).check(t, 200, `{"result":10}`)
	send(request(t, addr, "POST", "/v1/double", full+" ")).check(t, 413, "too_large")
	send(request(t, addr, "POST", "/v1/double", `{}`)).check(t, 400, "invalid_request")
}
