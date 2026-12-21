//go:build smoke

package probe_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/dev/internal/profile"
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

func (g group) probe(ctx context.Context, t *testing.T, bin, mode, outage string) {
	t.Helper()
	id := g.Containers[g.App.ID]
	network := "container:" + id
	var logs string
	if g.App.Mode == "ticker" {
		network = "none"
		logs = workerLogs(ctx, t, id, mode, time.Duration(g.App.Interval)*time.Millisecond)
	} else if g.App.Mode == "durable" {
		network = g.Network
	}
	peers := make(map[string]string, len(g.Peers))
	for key, p := range g.Peers {
		peers[key] = p.Listen
	}
	addresses, err := json.Marshal(peers)
	require(t, err)
	args := append(g.args("create", network), "--rm", "-i", "--label", "dev.smoke.role=probe",
		"--mount", mount(bin, "/probe"), "--entrypoint", "/probe",
		"-e", "SMOKE_MODE="+mode, "-e", "SMOKE_ADDR="+g.App.Listen,
		"-e", "SMOKE_PEERS="+string(addresses), "-e", "SMOKE_OUTAGE="+outage)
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
	probeID, createErr := createContainer(t, 20*time.Second, args)
	t.Logf("probe %s for %s owner %s", probeID, g.Project, g.Owner)
	defer func() {
		if t.Failed() && docker(t, "ps", "-aq", "--no-trunc", "--filter", "id="+probeID,
			"--filter", "label="+ownerLabel+g.Owner, "--filter", "label=dev.smoke.project="+g.Project) == probeID {
			docker(t, "rm", "-f", probeID)
		}
	}()
	require(t, createErr)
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
	invalid := []byte("Profile: local\nIntervalMillis: 0\n")
	if g.App.Kind != "worker" {
		values, err := profile.DecodeConfig(read(t, g.App.File))
		require(t, err)
		for key := range values {
			if strings.EqualFold(key, "ListenOn") {
				values[key] = "0.0.0.0:8080"
			}
		}
		invalid, err = yaml.Marshal(values)
		require(t, err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "invalid.yaml")
	require(t, os.WriteFile(path, invalid, 0444))
	private := filepath.Join(dir, "private.yaml")
	require(t, os.WriteFile(private, read(t, g.App.File), 0000))
	check := func(file string) {
		args := append(g.args("create", "none"), "--label", "dev.smoke.role=startup")
		if file != "" {
			args = append(args, "--mount", mount(file, configPath))
		}
		id, createErr := createContainer(t, 20*time.Second, append(args, g.App.Ref))
		defer docker(t, "rm", "-f", id)
		require(t, createErr)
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
	values, err := profile.DecodeConfig(read(t, g.App.File))
	require(t, err)
	for key := range values {
		switch strings.ToLower(key) {
		case "timeoutmillis":
			values[key] = 2000
		case "peers":
			peers := make(map[string]any, len(g.Peers))
			for id, peer := range g.Peers {
				name, _, _ := strings.Cut(id, "/")
				peers[name] = map[string]any{"Target": peer.Listen, "TimeoutMillis": 1900}
			}
			values[key] = peers
		}
	}
	config, err := yaml.Marshal(values)
	require(t, err)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require(t, err)
	g.App.File = filepath.Join(dir, "drain.yaml")
	g.App.Hash = fmt.Sprintf("%x", sha256.Sum256(config))
	require(t, os.WriteFile(g.App.File, config, 0444))
	clear(g.Containers)
	g.up(t)
	g.probe(ctx, t, bin, "drain", "")
}

func (g *group) verify(ctx context.Context, t *testing.T) evidence {
	bin := g.compile(ctx, t)
	g.invalidStartup(ctx, t)
	if g.App.Once {
		g.probe(ctx, t, bin, "setup", "")
	}
	app := g.up(t)
	result := evidence{image: g.App.image, Platform: g.App.Platform, UID: 65532, GID: 65532, ConfigHash: g.App.Hash,
		MigrationManifest: g.App.MigrationManifest, Mode: g.App.Mode, Role: g.App.Role,
		Checks: []string{"startup-refusals", "runtime-inspection"}}
	if g.App.Mode != "durable" {
		result.Checks = append(result.Checks, "healthy")
	}
	pg, cache := g.needsStores()
	if pg {
		result.Checks = append(result.Checks, "postgres-migration")
	}
	if cache {
		result.Checks = append(result.Checks, "valkey-acl")
	}
	if g.App.JetStream {
		result.Checks = append(result.Checks, "jetstream-mtls")
	}
	if g.App.Mode == "durable" {
		g.probe(ctx, t, bin, "effect", "")
		result.Checks = append(result.Checks, "durable-effect")
		if g.App.Once {
			result.Checks = append(result.Checks, "completed-pass", "cleanup")
			return result
		}
		terminate(t, app)
		g.probe(ctx, t, bin, "stopped", "")
		result.Checks = append(result.Checks, "stopped", "term", "cleanup")
		return result
	}
	ids := g.peerIDs()
	network := g.peerNetwork(app)
	for _, id := range ids {
		require(t, ctx.Err())
		g.launch(t, *g.Peers[id], network, "peer")
	}
	g.probe(ctx, t, bin, "healthy", "")
	if len(ids) != 0 {
		result.Peers = make(map[string]peerEvidence, len(ids))
		for _, id := range ids {
			require(t, ctx.Err())
			peer, container := g.Peers[id], g.Containers[id]
			t.Logf("%s stopping %s", g.App.ID, id)
			terminate(t, container)
			g.probe(ctx, t, bin, "outage", id)
			docker(t, "start", container)
			g.inspect(t, container, *peer, network)
			g.probe(ctx, t, bin, "healthy", "")
			result.Peers[id] = peerEvidence{image: peer.image, ConfigHash: peer.Hash, Checks: []string{"peer-outage", "peer-recovery"}}
			t.Logf("%s recovered with %s", g.App.ID, id)
		}
		for _, id := range ids {
			terminate(t, g.Containers[id])
		}
		terminate(t, app)
		g.removeProcesses(t)
		if g.Network == "" {
			g.ensureUnused(t)
		}
		g.controlled(ctx, t, bin)
		result.Checks = append(result.Checks, "drain")
	} else if g.App.Kind == "worker" {
		terminate(t, app)
		g.probe(ctx, t, bin, "stopped", "")
		result.Checks = append(result.Checks, "ticks", "stopped")
	} else {
		g.probe(ctx, t, bin, "drain", "")
		result.Checks = append(result.Checks, "drain")
	}
	result.Checks = append(result.Checks, "term", "cleanup")
	return result
}
