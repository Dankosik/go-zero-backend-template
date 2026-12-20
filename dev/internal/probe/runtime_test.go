//go:build smoke

package probe_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"gopkg.in/yaml.v2"
)

func terminate(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	run(t, exec.CommandContext(ctx, "docker", "kill", "--signal", "TERM", id))
	code := run(t, exec.CommandContext(ctx, "docker", "wait", id))
	state := docker(t, "inspect", "--format", "{{.State.ExitCode}} {{.State.OOMKilled}} {{.State.Status}}", id)
	if code != "0" || state != "0 false exited" {
		t.Fatalf("expected clean TERM exit, got %s", state)
	}
	checkLogs(t, id)
}

func checkLogs(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	if err != nil {
		t.Errorf("cannot inspect process output: %v", err)
	}
	if strings.Contains(string(data), probe.Marker) {
		t.Error("sensitive marker in process logs")
	}
}

func workerLogs(ctx context.Context, t *testing.T, id, mode string, interval time.Duration) string {
	if mode == "stopped" {
		return docker(t, "logs", id)
	}
	start := time.Now().UTC().Format(time.RFC3339Nano)
	deadline := time.Now().Add(2*interval + 5*time.Second)
	for {
		require(t, ctx.Err())
		logs := docker(t, "logs", "--since", start, id)
		if strings.Count(logs, "worker tick") >= 2 {
			return logs
		}
		if time.Now().After(deadline) {
			t.Fatal("worker made no progress")
		}
		time.Sleep(min(time.Second, max(150*time.Millisecond, interval/3)))
	}
}

func create(t *testing.T, args []string) string {
	id := createContainer(t, 20*time.Second, args)
	if !validDigest.MatchString("sha256:" + id) {
		t.Fatal("expected a full container ID")
	}
	return id
}

func (g group) probe(ctx context.Context, t *testing.T, bin, id, mode string) {
	t.Helper()
	network := "container:" + id
	var logs string
	if g.App.Mode == "ticker" {
		network = "none"
		logs = workerLogs(ctx, t, id, mode, time.Duration(g.App.Interval)*time.Millisecond)
	} else if g.App.Mode == "durable" {
		network = g.Network
	}
	args := append(g.args("create", network), "--rm", "-i", "--label", "dev.smoke.role=probe",
		"--mount", mount(bin, "/probe"), "--entrypoint", "/probe",
		"-e", "SMOKE_MODE="+mode, "-e", "SMOKE_ADDR="+g.App.Listen, "-e", "SMOKE_PEER="+g.App.Peer)
	if g.App.Mode == "durable" {
		args = append(args, "--mount", mount(g.App.File, configPath))
		for dst, src := range g.App.Secrets {
			args = append(args, "--mount", mount(src, dst))
		}
		if g.App.Observer != "" {
			args = append(args, "--mount", mount(g.App.Observer, "/observer"))
		}
	}
	args = append(args, g.App.Ref, "-test.v", "-test.run=^TestSmoke$", "-test.timeout=20s")
	probeID := create(t, args)
	t.Logf("probe %s for %s owner %s", probeID, g.Project, g.Owner)
	defer func() {
		if t.Failed() && docker(t, "ps", "-aq", "--no-trunc", "--filter", "id="+probeID,
			"--filter", "label="+ownerLabel+g.Owner, "--filter", "label=dev.smoke.project="+g.Project) == probeID {
			docker(t, "rm", "-f", probeID)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "start", "-ai", probeID)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Stdin = strings.NewReader(logs)
	stdout, err := cmd.StdoutPipe()
	require(t, err)
	require(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	term, pass, effect := false, false, false
	phase := "operation"
	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		line := lines.Text()
		if strings.Contains(line, probe.Marker) {
			t.Error("sensitive marker in smoke probe output")
		}
		switch {
		case line == "SMOKE_EFFECT":
			if mode != "effect" || effect {
				t.Fatal("unexpected or repeated durable effect")
			}
			effect = true
		case line == "SMOKE_TERM":
			if mode != "drain" || term {
				t.Fatal("unexpected or repeated TERM barrier")
			}
			term = true
			phase = "admission"
			terminate(t, id)
		case line == "SMOKE_WAIT_CLOSED":
			phase = "listener"
		case line == "SMOKE_FINISH_REQUEST":
			phase = "in-flight request"
		case strings.HasPrefix(line, "--- PASS: TestSmoke ("):
			pass = true
		case strings.Contains(line, "--- SKIP:"):
			t.Error("smoke test skipped")
		}
	}
	require(t, lines.Err())
	err = cmd.Wait()
	if bytes.Contains(stderr.Bytes(), []byte(probe.Marker)) {
		t.Error("sensitive marker in smoke probe stderr")
	}
	if err != nil || term != (mode == "drain") || effect != (mode == "effect") || !pass {
		t.Fatalf("%s %s probe failed during %s (%v, TERM=%t, passed=%t)", g.App.ID, mode, phase, err, term, pass)
	}
	if id != "" {
		checkLogs(t, id)
	}
	t.Logf("%s %s passed", g.App.ID, mode)
}

func (g group) invalidStartup(ctx context.Context, t *testing.T) {
	invalid := "Profile: local\nListenOn: 0.0.0.0:8080\nTimeoutMillis: 1000\nMaxBytes: 4096\nMaxConcurrent: 32\n"
	if g.App.Peer != "" {
		invalid += "Peer:\n  Target: " + g.App.Peer + "\n  TimeoutMillis: 400\n"
	}
	if g.App.Kind == "worker" {
		invalid = "Profile: local\nIntervalMillis: 0\n"
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "invalid.yaml")
	require(t, os.WriteFile(path, []byte(invalid), 0444))
	private := filepath.Join(dir, "private.yaml")
	require(t, os.WriteFile(private, read(t, g.App.File), 0000))
	check := func(file string) {
		args := append(g.args("create", "none"), "--label", "dev.smoke.role=startup")
		if file != "" {
			args = append(args, "--mount", mount(file, configPath))
		}
		id := create(t, append(args, g.App.Ref))
		defer docker(t, "rm", "-f", id)
		ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
		out, err := exec.CommandContext(ctx, "docker", "start", "--attach", id).CombinedOutput()
		cancel()
		state := docker(t, "inspect", "--format", "{{.State.ExitCode}} {{.State.OOMKilled}} {{.State.Status}}", id)
		if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || state != "1 false exited" || len(out) == 0 || strings.Contains(string(out), probe.Marker) {
			t.Fatalf("%s startup with missing or invalid config %q must fail with exit 1 (%v)", g.App.ID, filepath.Base(file), err)
		}
	}
	check("")
	check(path)
	check(private)
}

func (g *group) controlled(ctx context.Context, t *testing.T, bin string) {
	config := fmt.Sprintf("Profile: local\nListenOn: %s\nTimeoutMillis: 2000\nMaxBytes: 4096\nMaxConcurrent: 32\nPeer:\n  Target: %s\n  TimeoutMillis: 1900\n", g.App.Listen, g.App.Peer)
	if g.Network != "" {
		var values map[string]any
		require(t, yaml.UnmarshalStrict(read(t, g.App.File), &values))
		values["TimeoutMillis"] = 2000
		values["Peer"] = map[string]any{"Target": g.App.Peer, "TimeoutMillis": 1900}
		data, err := yaml.Marshal(values)
		require(t, err)
		config = string(data)
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require(t, err)
	g.App.File = filepath.Join(dir, "drain.yaml")
	g.App.Hash = fmt.Sprintf("%x", sha256.Sum256([]byte(config)))
	require(t, os.WriteFile(g.App.File, []byte(config), 0444))
	g.AppContainer, g.PeerContainer, g.Peer = "", "", nil
	app := g.up(t)
	g.probe(ctx, t, bin, app, "drain")
}

func (g *group) verify(ctx context.Context, t *testing.T) evidence {
	bin := g.compile(ctx, t)
	g.invalidStartup(ctx, t)
	if g.App.Once {
		g.probe(ctx, t, bin, "", "setup")
	}
	app := g.up(t)
	result := evidence{image: g.App.image, Platform: g.App.Platform, UID: 65532, GID: 65532, ConfigHash: g.App.Hash,
		MigrationManifest: g.App.MigrationManifest, Mode: g.App.Mode, Role: g.App.Role,
		Checks: []string{"startup-refusals", "runtime-inspection"}}
	if g.App.Mode != "durable" {
		result.Checks = append(result.Checks, "healthy")
	}
	if g.App.Postgres || g.Peer != nil && g.Peer.Postgres {
		result.Checks = append(result.Checks, "postgres-migration")
	}
	if g.App.Cache || g.Peer != nil && g.Peer.Cache {
		result.Checks = append(result.Checks, "valkey-acl")
	}
	if g.App.JetStream {
		result.Checks = append(result.Checks, "jetstream-mtls")
	}
	if g.App.Mode == "durable" {
		g.probe(ctx, t, bin, app, "effect")
		result.Checks = append(result.Checks, "durable-effect")
		if g.App.Once {
			result.Checks = append(result.Checks, "completed-pass", "cleanup")
			return result
		}
		terminate(t, app)
		g.probe(ctx, t, bin, app, "stopped")
		result.Checks = append(result.Checks, "stopped", "term", "cleanup")
		return result
	}
	if g.Peer != nil {
		peer := g.startPeer(t, app)
		g.probe(ctx, t, bin, app, "healthy")
		terminate(t, peer)
		g.probe(ctx, t, bin, app, "outage")
		docker(t, "start", peer)
		g.inspect(t, peer, *g.Peer, g.peerNetwork(app))
		g.probe(ctx, t, bin, app, "healthy")
		terminate(t, peer)
		terminate(t, app)
		result.Peers = []image{g.Peer.image}
		g.removeProcesses(t)
		if g.Network == "" {
			g.ensureUnused(t)
		}
		g.controlled(ctx, t, bin)
		result.Checks = append(result.Checks, "peer-outage", "peer-recovery", "drain")
	} else {
		g.probe(ctx, t, bin, app, "healthy")
		if g.App.Kind == "worker" {
			terminate(t, app)
			g.probe(ctx, t, bin, app, "stopped")
			result.Checks = append(result.Checks, "ticks", "stopped")
		} else {
			g.probe(ctx, t, bin, app, "drain")
			result.Checks = append(result.Checks, "drain")
		}
	}
	result.Checks = append(result.Checks, "term", "cleanup")
	return result
}
