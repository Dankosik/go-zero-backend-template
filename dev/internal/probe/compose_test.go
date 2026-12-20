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

func (g group) up(t *testing.T) string {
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
	t.Logf("%s configuration sha256=%s", g.App.ID, g.App.Hash)
	g.compose(t, "up", "--detach", "--no-build", "--pull", "never", "app")
	id := g.appID(t)
	g.inspect(t, id, g.App, "none")
	return id
}

func (g group) appID(t *testing.T) string {
	return docker(t, "ps", "--no-trunc", "--quiet", "--filter", "label="+ownerLabel+g.Owner, "--filter", "label=com.docker.compose.project="+g.Project)
}

func (g group) containers(t *testing.T, label string) []string {
	return strings.Fields(docker(t, "ps", "-aq", "--no-trunc", "--filter", "label="+label))
}

func (g group) ensureUnused(t *testing.T) {
	project := "com.docker.compose.project=" + g.Project
	if len(g.containers(t, project)) != 0 || len(g.containers(t, ownerLabel+g.Owner)) != 0 ||
		docker(t, "network", "ls", "-q", "--filter", "label="+project) != "" ||
		docker(t, "volume", "ls", "-q", "--filter", "label="+project) != "" {
		t.Fatalf("refusing to reuse resources for %s", g.Project)
	}
}

func (g group) cleanup(t *testing.T) {
	owned := g.containers(t, ownerLabel+g.Owner)
	project := g.containers(t, "com.docker.compose.project="+g.Project)
	for _, id := range project {
		if !slices.Contains(owned, id) {
			t.Fatalf("foreign container in %s, refusing cleanup", g.Project)
		}
	}
	for _, id := range owned {
		if !slices.Contains(project, id) {
			if docker(t, "inspect", "--format", `{{index .Config.Labels "dev.smoke.project"}}`, id) != g.Project {
				t.Fatal("foreign container shares the owner label, refusing cleanup")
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
	}
	if len(project) > 0 {
		g.compose(t, "down", "--timeout", "8")
	}
	g.ensureUnused(t)
}

func (g group) args(network string) []string {
	return []string{"run", "--platform", g.App.Platform, "--pull=never", "--network=" + network,
		"--label", ownerLabel + g.Owner, "--label", "dev.smoke.project=" + g.Project,
		"--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges:true",
		"--cpus=1", "--memory=256m", "--pids-limit=128"}
}

func mount(source, target string) string {
	return "type=bind,source=" + source + ",target=" + target + ",readonly"
}

func (g group) startPeer(t *testing.T, appID string) string {
	return g.launch(t, *g.Peer, g.peerNetwork(appID), "peer")
}

func (g group) peerNetwork(appID string) string {
	if g.Network != "" {
		return g.Network
	}
	return "container:" + appID
}

func createContainer(t *testing.T, budget time.Duration, args []string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Cancel = nil
	cmd.WaitDelay = 45 * time.Second
	id := run(t, cmd)
	require(t, ctx.Err())
	return id
}

func (g group) launch(t *testing.T, p process, network, role string) string {
	t.Helper()
	t.Logf("%s configuration sha256=%s", p.ID, p.Hash)
	args := append(g.args(network), "-d", "--label", "dev.smoke.role="+role, "--mount", mount(p.File, configPath))
	for destination, source := range p.Secrets {
		args = append(args, "--mount", mount(source, destination))
	}
	id := createContainer(t, 20*time.Second, append(args, p.Ref))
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

func (g group) interactive(t *testing.T, action, file string) {
	var saved group
	data, err := os.ReadFile(file)
	switch {
	case err == nil:
		require(t, json.Unmarshal(data, &saved))
		if saved.Project != g.Project || !regexp.MustCompile(`^[a-z2-7]{26}$`).MatchString(saved.Owner) {
			t.Fatal("invalid group ownership")
		}
		g.Owner = saved.Owner
		if action == "down" || action == "up" && !reflect.DeepEqual(g, saved) {
			t.Logf("removing %s on request or because image/config changed", g.Project)
			saved.cleanup(t)
			require(t, os.Remove(file))
			if action == "down" {
				return
			}
			break
		}
		app := saved.appID(t)
		saved.inspect(t, app, saved.App, "none")
		if saved.Peer != nil {
			id := docker(t, "ps", "--no-trunc", "--quiet", "--filter", "label="+ownerLabel+saved.Owner, "--filter", "label=dev.smoke.role=peer")
			saved.inspect(t, id, *saved.Peer, "container:"+app)
		}
		saved.probe(t, saved.compile(t), app, "healthy")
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
	write(t, file, g)
	t.Cleanup(func() {
		if t.Failed() {
			g.cleanup(t)
			require(t, os.Remove(file))
		}
	})
	bin := g.compile(t)
	app := g.up(t)
	if g.Peer != nil {
		g.startPeer(t, app)
	}
	g.probe(t, bin, app, "healthy")
	t.Logf("healthy, run just probe %s", g.App.ID)
}

func (g group) compile(t *testing.T) string {
	service, command, _ := strings.Cut(g.App.ID, "/")
	bin := filepath.Join(t.TempDir(), "probe")
	cmd := exec.CommandContext(t.Context(), "go", "test", "-c", "-mod=readonly", "-tags", "smoke", "-o", bin, "./services/"+service+"/smoke/"+command)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+strings.TrimPrefix(g.App.Platform, "linux/"), "CGO_ENABLED=0")
	cmd.Stderr = os.Stderr
	run(t, cmd)
	require(t, os.Chmod(bin, 0555))
	return bin
}
