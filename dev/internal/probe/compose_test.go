//go:build smoke

package probe_test

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
)

const ownerLabel = "dev.smoke.owner="

func (g group) compose(t *testing.T, action ...string) string {
	root, err := os.Getwd()
	require(t, err)
	args := []string{"compose", "--project-directory", root, "--env-file", "/dev/null", "-p", g.Project, "-f", "deploy/compose.yaml"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append(args, action...)...)
	for _, env := range os.Environ() {
		if !strings.HasPrefix(env, "COMPOSE_") && !strings.HasPrefix(env, "APP_") {
			cmd.Env = append(cmd.Env, env)
		}
	}
	cmd.Env = append(cmd.Env, "COMPOSE_DISABLE_ENV_FILE=1", "APP_IMAGE="+g.App.Ref, "APP_PLATFORM="+g.App.Platform, "APP_CONFIG="+g.App.File, "APP_OWNER="+g.Owner)
	return run(t, cmd)
}

func (g *group) up(t *testing.T) string {
	if g.Network != "" {
		return g.launch(t, g.App, g.Network, "app")
	}
	var model struct {
		Name     string `json:"name"`
		Services map[string]struct {
			Image    string            `json:"image"`
			Network  string            `json:"network_mode"`
			Pull     string            `json:"pull_policy"`
			Platform string            `json:"platform"`
			Labels   map[string]string `json:"labels"`
			Volumes  []struct {
				Source   string `json:"source"`
				Target   string `json:"target"`
				ReadOnly bool   `json:"read_only"`
			} `json:"volumes"`
			Entrypoint any    `json:"entrypoint"`
			Command    any    `json:"command"`
			User       string `json:"user"`
		} `json:"services"`
	}
	require(t, json.Unmarshal([]byte(g.compose(t, "config", "--format", "json")), &model))
	app := model.Services["app"]
	if model.Name != g.Project || len(model.Services) != 1 || app.Image != g.App.Ref || app.Network != "none" ||
		app.Labels["dev.smoke.owner"] != g.Owner || app.Platform != g.App.Platform || app.Pull != "never" ||
		len(app.Volumes) != 1 || !app.Volumes[0].ReadOnly || app.Volumes[0].Target != configPath || app.Volumes[0].Source != g.App.File ||
		app.Entrypoint != nil || app.Command != nil || app.User != "" {
		t.Fatal("unexpected Compose configuration")
	}
	t.Logf("%s configuration sha256=%s image %s project %s owner %s", g.App.ID, g.App.Hash, g.App.ImageID, g.Project, g.Owner)
	g.compose(t, "up", "--detach", "--no-build", "--pull", "never", "app")
	id := g.containerID(t, g.App)
	g.Containers[g.App.ID] = id
	g.inspect(t, id, g.App, "none")
	return id
}

func (g group) containerID(t *testing.T, p process) string {
	project, role := "com.docker.compose.project=", "com.docker.compose.service=app"
	peer := p.ID != g.App.ID
	if g.Network != "" {
		project, role = "dev.smoke.project=", "dev.smoke.role=app"
	}
	if peer {
		project, role = "dev.smoke.project=", "dev.smoke.role=peer"
	}
	args := []string{"ps", "-aq", "--no-trunc", "--filter", "label=" + ownerLabel + g.Owner,
		"--filter", "label=" + project + g.Project, "--filter", "label=" + role}
	if peer || g.Network != "" {
		args = append(args, "--filter", "label=dev.smoke.command="+p.ID)
	}
	id := docker(t, args...)
	want := g.Containers[p.ID]
	if id != "" && (!validDigest.MatchString("sha256:"+id) || want != "" && id != want ||
		docker(t, "inspect", "--format", "{{.Image}}", id) != p.ImageID) {
		t.Fatalf("unexpected container for %s in %s, refusing to use it", p.ID, g.Project)
	}
	if id != "" && peer &&
		docker(t, "inspect", "--format", "{{.HostConfig.NetworkMode}}", id) != g.peerNetwork(g.Containers[g.App.ID]) {
		t.Fatalf("%s in %s belongs to a different network", p.ID, g.Project)
	}
	return id
}

func (g group) ensureUnused(t *testing.T) {
	hasContainers := func(label string) bool {
		return docker(t, "ps", "-aq", "--no-trunc", "--filter", "label="+label) != ""
	}
	project := "com.docker.compose.project=" + g.Project
	if hasContainers(project) || hasContainers(ownerLabel+g.Owner) ||
		docker(t, "network", "ls", "-q", "--filter", "label="+project) != "" ||
		docker(t, "volume", "ls", "-q", "--filter", "label="+project) != "" {
		t.Fatalf("conflicting or leftover resources for project %s owner %s, see deploy/README.md", g.Project, g.Owner)
	}
}

func (g group) removeProcesses(t *testing.T) {
	remove := func(id string) {
		if id == "" {
			return
		}
		t.Logf("removing %s from %s owner %s", id, g.Project, g.Owner)
		if !t.Failed() && docker(t, "inspect", "--format", "{{.State.Running}}", id) == "true" {
			docker(t, "stop", "--timeout", "8", id)
		}
		docker(t, "rm", "-f", id)
	}
	for _, peer := range g.Peers {
		remove(g.containerID(t, *peer))
	}
	remove(g.containerID(t, g.App))
}

func (g group) cleanup(t *testing.T) {
	g.removeProcesses(t)
	g.cleanupStores(t)
}

func (g group) cleanupStores(t *testing.T) {
	for _, id := range slices.Backward(g.storeIDs) {
		if docker(t, "ps", "-aq", "--no-trunc", "--filter", "id="+id, "--filter", "label="+ownerLabel+g.Owner,
			"--filter", "label=dev.smoke.project="+g.Project) != id {
			t.Fatalf("cannot confirm ownership of store %s in %s", id, g.Project)
		}
		role := docker(t, "inspect", "--format", `{{index .Config.Labels "dev.smoke.role"}}`, id)
		if role == "postgres" {
			if err := probe.StopPostgres(id); err != nil {
				t.Error(err)
			}
		} else if !t.Failed() && docker(t, "inspect", "--format", "{{.State.Running}}", id) == "true" {
			docker(t, "stop", "--timeout", "8", id)
		}
		if role == "valkey" || role == "nats" {
			checkLogs(t, id)
		}
		docker(t, "rm", "-fv", id)
	}
	g.ensureUnused(t)
}

func (g group) args(action, network string) []string {
	return []string{action, "--platform", g.App.Platform, "--pull=never", "--network=" + network,
		"--label", ownerLabel + g.Owner, "--label", "dev.smoke.project=" + g.Project,
		"--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges:true",
		"--cpus=1", "--memory=256m", "--pids-limit=128"}
}

func mount(source, target string) string {
	return "type=bind,source=" + source + ",target=" + target + ",readonly"
}

func (g group) peerNetwork(appID string) string {
	if g.Network != "" {
		return g.Network
	}
	return "container:" + appID
}

func createContainer(t *testing.T, budget time.Duration, args []string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Cancel = nil
	cmd.WaitDelay = 45 * time.Second
	id := run(t, cmd)
	if !validDigest.MatchString("sha256:" + id) {
		t.Fatal("expected a full container ID")
	}
	return id, ctx.Err()
}

func (g *group) launch(t *testing.T, p process, network, role string) string {
	t.Helper()
	t.Logf("%s configuration sha256=%s", p.ID, p.Hash)
	args := append(g.args("run", network), "-d", "--label", "dev.smoke.role="+role,
		"--label", "dev.smoke.command="+p.ID, "--mount", mount(p.File, configPath))
	for destination, source := range p.Secrets {
		args = append(args, "--mount", mount(source, destination))
	}
	id, err := createContainer(t, 20*time.Second, append(args, p.Ref))
	g.Containers[p.ID] = id
	t.Logf("%s container %s", p.ID, id)
	require(t, err)
	if p.Once && docker(t, "wait", id) != "0" {
		t.Fatal("one-shot worker did not complete successfully")
	}
	g.inspect(t, id, p, network)
	return id
}

func (g group) inspect(t *testing.T, id string, p process, network string) {
	if !validDigest.MatchString("sha256:" + id) {
		t.Fatalf("missing running container for %s", p.ID)
	}
	var c struct {
		Image, Path string
		Args        []string
		Config      struct {
			runtimeConfig
			Image  string
			Labels map[string]string
		}
		State struct {
			Running, OOMKilled bool
			Pid                int
		}
		Mounts []struct {
			Type, Source, Destination string
			RW                        bool
		}
		HostConfig struct {
			Privileged, ReadonlyRootfs, PublishAllPorts bool
			CapAdd, CapDrop, SecurityOpt                []string
			Memory, NanoCpus, PidsLimit                 int64
			NetworkMode                                 string
			PortBindings                                map[string]any
		}
	}
	require(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .}}", id)), &c))
	h := c.HostConfig
	if network != "none" && (c.Config.Labels["dev.smoke.command"] != p.ID || c.Config.Labels["dev.smoke.project"] != g.Project) {
		t.Fatalf("%s direct container ownership mismatch", p.ID)
	}
	files := map[string]string{configPath: p.File}
	for dst, src := range p.Secrets {
		files[dst] = src
	}
	for _, binding := range c.Mounts {
		if binding.Type != "bind" || binding.RW || binding.Source == "" || files[binding.Destination] != binding.Source {
			t.Fatalf("%s has unexpected runtime files", p.ID)
		}
		delete(files, binding.Destination)
	}
	if c.Image != p.ImageID || c.Config.Image != p.Ref || !c.Config.valid() || c.Path != "/app" || !slices.Equal(c.Args, c.Config.Cmd) ||
		c.State.Running == p.Once || c.State.OOMKilled || c.Config.Labels["dev.smoke.owner"] != g.Owner ||
		len(files) != 0 || h.PublishAllPorts ||
		!h.ReadonlyRootfs || h.Privileged || h.NetworkMode != network || len(h.PortBindings) > 0 || len(h.CapAdd) > 0 ||
		!slices.Equal(h.CapDrop, []string{"ALL"}) || !slices.Contains(h.SecurityOpt, "no-new-privileges:true") ||
		h.Memory != 256<<20 || h.NanoCpus != 1e9 || h.PidsLimit != 128 || fmt.Sprintf("%x", sha256.Sum256(read(t, p.File))) != p.Hash {
		t.Fatalf("%s runtime image, config, network or isolation mismatch", p.ID)
	}
	if p.Once {
		checkLogs(t, id)
		return
	}
	ps := docker(t, "top", id, "-eo", "pid,user,group")
	for line := range strings.SplitSeq(ps, "\n") {
		row := strings.Fields(line)
		if len(row) == 3 && row[0] == strconv.Itoa(c.State.Pid) && row[1] == "65532" && row[2] == "65532" {
			return
		}
	}
	t.Fatalf("%s PID 1 must run with UID and GID 65532", p.ID)
}

func (g group) interactive(ctx context.Context, t *testing.T, action, file string) {
	var saved group
	data, err := os.ReadFile(file)
	switch {
	case err == nil:
		require(t, json.Unmarshal(data, &saved, json.RejectUnknownMembers(true)))
		if saved.Project != g.Project || saved.App.ID != g.App.ID || !regexp.MustCompile(`^[a-z2-7]{26}$`).MatchString(saved.Owner) {
			t.Fatal("invalid group ownership")
		}
		for id, p := range saved.Peers {
			if p == nil || id != p.ID || id == saved.App.ID || !validID.MatchString(id) {
				t.Fatal("invalid peer ownership")
			}
		}
		for id, container := range saved.Containers {
			if id != saved.App.ID && saved.Peers[id] == nil || !validDigest.MatchString("sha256:"+container) {
				t.Fatal("invalid saved container identity")
			}
		}
		if !saved.Starting && len(saved.Containers) != 1+len(saved.Peers) {
			t.Fatal("incomplete saved container identities")
		}
		if saved.Starting && action != "down" {
			t.Fatalf("incomplete startup, check deploy/README.md before running just down %s", saved.App.ID)
		}
		if action == "down" || action == "up" && (!reflect.DeepEqual(g.App, saved.App) || !reflect.DeepEqual(g.Peers, saved.Peers)) {
			t.Logf("removing %s on request or because image/config changed", g.Project)
			saved.cleanup(t)
			require(t, os.Remove(file))
			if action == "down" {
				return
			}
			break
		}
		app := saved.containerID(t, saved.App)
		saved.inspect(t, app, saved.App, "none")
		for _, peer := range saved.Peers {
			id := saved.containerID(t, *peer)
			saved.inspect(t, id, *peer, "container:"+app)
		}
		saved.probe(ctx, t, saved.compile(ctx, t), "healthy", "")
		t.Logf("healthy, run just probe %s", saved.App.ID)
		return
	case !errors.Is(err, os.ErrNotExist):
		t.Fatal(err)
	case action == "down":
		return
	case action != "up":
		t.Fatal("start the group first")
	}
	g.ensureUnused(t)
	bin := g.compile(ctx, t)
	g.Starting = true
	write(t, file, g)
	save := func() {
		next := file + "." + g.Owner
		write(t, next, g)
		require(t, os.Rename(next, file))
	}
	t.Cleanup(func() {
		if err := ctx.Err(); err != nil && !t.Failed() {
			t.Error(err)
		}
		if t.Failed() {
			t.Logf("keeping %s for recovery with just down %s, see deploy/README.md", file, g.App.ID)
			defer g.cleanup(t)
			if !g.Starting {
				g.Starting = true
				save()
			}
		}
	})
	app := g.up(t)
	save()
	for _, id := range g.peerIDs() {
		require(t, ctx.Err())
		g.launch(t, *g.Peers[id], g.peerNetwork(app), "peer")
		save()
	}
	g.probe(ctx, t, bin, "healthy", "")
	require(t, ctx.Err())
	g.Starting = false
	save()
	t.Logf("healthy, run just probe %s", g.App.ID)
}

func (g group) compile(ctx context.Context, t *testing.T) string {
	service, command, _ := strings.Cut(g.App.ID, "/")
	bin := filepath.Join(t.TempDir(), "probe")
	pkg := filepath.Join(g.sourceRoot, "services", service, "smoke", command)
	cmd := exec.CommandContext(ctx, "go", "test", "-c", "-mod=readonly", "-tags", "smoke", "-o", bin, "./"+pkg)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+strings.TrimPrefix(g.App.Platform, "linux/"), "CGO_ENABLED=0")
	cmd.Stderr = os.Stderr
	run(t, cmd)
	require(t, os.Chmod(bin, 0555))
	return bin
}
