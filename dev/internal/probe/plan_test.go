//go:build smoke

package probe_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/core/conf"
)

type target struct {
	ID    string   `json:"id"`
	Kind  string   `json:"kind"`
	Peers []string `json:"peers"`
}

type image struct {
	ID     string `json:"id"`
	Ref    string `json:"ref"`
	Digest string `json:"digest"`
	Config string `json:"config"`
}

type evidence struct {
	image
	Platform   string   `json:"platform"`
	ConfigHash string   `json:"config_sha256"`
	Exit       int      `json:"exit"`
	UID        int      `json:"uid"`
	GID        int      `json:"gid"`
	Checks     []string `json:"checks"`
	Peers      []image  `json:"peers"`
}

type process struct {
	image
	Kind, Platform, ImageID, File, Hash, Listen, Peer string
	Interval                                          int64
}

type group struct {
	Project, Owner              string
	App                         process
	Peer                        *process
	AppContainer, PeerContainer string
	Starting                    bool
}

func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func run(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %s failed (%v)", filepath.Base(cmd.Path), cmd.Args[1], err)
	}
	return strings.TrimSpace(string(out))
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return run(t, exec.CommandContext(ctx, "docker", args...))
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require(t, err)
	return data
}

func write(t *testing.T, path string, value any) {
	t.Helper()
	out, err := json.Marshal(value)
	require(t, err)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	require(t, err)
	_, err = file.Write(append(out, '\n'))
	require(t, errors.Join(err, file.Close()))
}

var (
	validID     = regexp.MustCompile(`^[a-z][a-z0-9]{0,30}/[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
	validDigest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

const configPath = "/config/service.yaml"

type runtimeConfig struct {
	User            string
	Entrypoint, Cmd []string
}

func (c runtimeConfig) valid() bool {
	return c.User == "65532:65532" && slices.Equal(c.Entrypoint, []string{"/app"}) && slices.Equal(c.Cmd, []string{"-f", configPath})
}

func resolve(t *testing.T, dir string, ref string, role target) process {
	id := role.ID
	p := process{image: image{ID: id, Ref: ref}, Kind: role.Kind}
	if dir != "" {
		var record struct {
			ID         string `json:"id"`
			Digest     string `json:"digest"`
			Manifest   string `json:"manifest"`
			Repository string `json:"repository"`
			Config     string `json:"config"`
			Platform   string `json:"platform"`
		}
		require(t, json.Unmarshal(read(t, filepath.Join(dir, "images", id, "image.json")), &record))
		if record.ID != id || record.Platform != "linux/amd64" || record.Repository == "" || strings.HasPrefix(ref, "-") ||
			!validDigest.MatchString(record.Digest) || !validDigest.MatchString(record.Manifest) || !validDigest.MatchString(record.Config) ||
			ref != record.Repository+"@"+record.Manifest {
			t.Fatalf("%s image evidence does not identify the planned Linux manifest", id)
		}
		p.Digest, p.Config = record.Digest, record.Config
	} else if !validDigest.MatchString(ref) {
		t.Fatalf("%s requires a local image ID", id)
	}
	var img struct {
		ID               string `json:"Id"`
		Os, Architecture string
		Config           runtimeConfig
		RepoDigests      []string
	}
	require(t, json.Unmarshal([]byte(docker(t, "image", "inspect", "--format", "{{json .}}", ref)), &img))
	p.ImageID, p.Platform = img.ID, img.Os+"/"+img.Architecture
	if !img.Config.valid() || img.Os != "linux" || !validDigest.MatchString(img.ID) {
		t.Fatalf("%s requires a non-root Linux image with the configured /app entrypoint and arguments", id)
	}
	if dir == "" {
		if img.ID != ref {
			t.Fatal("local image ID changed")
		}
	} else if p.Platform != "linux/amd64" || !slices.Contains(img.RepoDigests, ref) || img.ID != p.Config && !strings.HasSuffix(ref, "@"+img.ID) {
		t.Fatalf("%s pulled image does not match manifest/config", id)
	}
	service, command, _ := strings.Cut(id, "/")
	path, err := filepath.Abs(filepath.Join("services", service, "etc", command+".yaml"))
	require(t, err)
	resolved, err := filepath.EvalSymlinks(path)
	require(t, err)
	if path != resolved {
		t.Fatalf("%s must be a regular configuration file", path)
	}
	data := read(t, path)
	p.File, p.Hash = path, fmt.Sprintf("%x", sha256.Sum256(data))
	if p.Kind == "worker" {
		var config struct{ IntervalMillis int64 }
		require(t, conf.LoadFromYamlBytes(data, &config))
		if config.IntervalMillis < 100 || config.IntervalMillis > 60000 {
			t.Fatal("invalid worker interval")
		}
		p.Interval = config.IntervalMillis
	} else {
		var config struct{ ListenOn string }
		require(t, conf.LoadFromYamlBytes(data, &config))
		p.Listen = config.ListenOn
		if len(role.Peers) != 0 {
			var remote struct{ Peer struct{ Target string } }
			require(t, conf.LoadFromYamlBytes(data, &remote))
			p.Peer = remote.Peer.Target
		}
	}
	return p
}

func TestContainers(t *testing.T) {
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	t.Chdir("../../..")
	root, err := os.Getwd()
	require(t, err)
	root, err = filepath.EvalSymlinks(root)
	require(t, err)
	t.Chdir(root)
	action, arg := os.Getenv("SMOKE_ACTION"), os.Getenv("SMOKE_TARGET")
	var dir string
	var plan []byte
	var refsPath string
	batch := action == "verify" || action == "runtime"
	switch action {
	case "verify", "runtime":
		if !filepath.IsAbs(arg) {
			t.Fatal("batch verification requires an absolute directory")
		}
		if action == "verify" {
			dir = arg
		}
		refsPath = filepath.Join(arg, "refs.json")
		plan = read(t, filepath.Join(arg, "plan.json"))
	case "up", "smoke":
		snapshot := os.Getenv("SMOKE_SNAPSHOT")
		if !filepath.IsAbs(snapshot) {
			t.Fatal("local startup requires an image snapshot")
		}
		refsPath = filepath.Join(snapshot, "refs.json")
		plan = read(t, filepath.Join(snapshot, "plan.json"))
	case "probe", "down":
		if action == "down" && validID.MatchString(arg) {
			interactive(ctx, t, root, target{ID: arg}, action, nil, nil)
			require(t, ctx.Err())
			return
		}
		plan = []byte(run(t, exec.CommandContext(ctx, "go", "run", "./dev/repo", "list", "--json")))
	default:
		t.Fatal("expected up, probe, down, smoke, runtime or verify")
	}
	var parsed struct {
		Targets []target `json:"targets"`
	}
	require(t, json.Unmarshal(plan, &parsed))
	roles := make(map[string]target)
	for _, role := range parsed.Targets {
		if !validID.MatchString(role.ID) || roles[role.ID].ID != "" || !slices.Contains([]string{"api", "rpc", "worker"}, role.Kind) || len(role.Peers) > 1 {
			t.Fatal("invalid or duplicate smoke target")
		}
		roles[role.ID] = role
	}
	if len(roles) == 0 {
		t.Fatal("empty smoke plan")
	}
	var refs map[string]string
	if refsPath != "" {
		require(t, json.Unmarshal(read(t, refsPath), &refs))
	}
	if !batch && arg == "" && len(parsed.Targets) == 1 {
		arg = parsed.Targets[0].ID
	}
	if !batch && !strings.Contains(arg, "/") {
		arg += "/" + arg
	}
	if !batch && roles[arg].ID == "" {
		t.Fatal("unknown target")
	}
	if !batch && refsPath != "" && len(refs) != 1+len(roles[arg].Peers) {
		t.Fatal("local image snapshot does not match the requested group")
	}
	for _, role := range parsed.Targets {
		if !batch && role.ID != arg {
			continue
		}
		t.Run(role.ID, func(t *testing.T) {
			require(t, ctx.Err())
			if action == "up" || action == "probe" || action == "down" {
				interactive(ctx, t, root, role, action, refs, roles)
				require(t, ctx.Err())
				return
			}
			g := group{Owner: strings.ToLower(rand.Text())}
			g.Project = "smoke-" + g.Owner
			g.load(t, dir, refs, roles, role)
			var result evidence
			passed := t.Run("isolated", func(t *testing.T) {
				t.Logf("%s owner %s", g.Project, g.Owner)
				g.ensureUnused(t)
				t.Cleanup(func() { g.cleanup(t) })
				result = g.verify(ctx, t)
			})
			require(t, ctx.Err())
			if passed && dir != "" {
				write(t, filepath.Join(dir, "images", role.ID, "smoke.json"), result)
			}
		})
	}
}

func interactive(ctx context.Context, t *testing.T, root string, role target, action string, refs map[string]string, roles map[string]target) {
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(root+"\x00"+role.ID)))[:24]
	g := group{Project: "local-" + key, Owner: strings.ToLower(rand.Text())}
	state := filepath.Join("out", "local", "compose", key)
	require(t, os.MkdirAll(state, 0700))
	lock := filepath.Join(state, "lock")
	deadline := time.After(3 * time.Minute)
	for {
		err := os.Mkdir(lock, 0700)
		if !errors.Is(err, os.ErrExist) {
			require(t, err)
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-deadline:
			t.Fatalf("timed out waiting for %s, see deploy/README.md", lock)
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Cleanup(func() { require(t, os.Remove(lock)) })
	if action == "up" {
		g.load(t, "", refs, roles, role)
	}
	g.interactive(ctx, t, action, filepath.Join(state, "state.json"))
}

func (g *group) load(t *testing.T, dir string, refs map[string]string, roles map[string]target, role target) {
	g.App = resolve(t, dir, refs[role.ID], role)
	if len(role.Peers) == 1 {
		id := role.Peers[0]
		if role.Kind != "api" || roles[id].Kind != "rpc" {
			t.Fatal("expected one RPC peer of an API")
		}
		peer := resolve(t, dir, refs[id], roles[id])
		if peer.Listen != g.App.Peer || peer.Platform != g.App.Platform {
			t.Fatal("peer address or platform mismatch")
		}
		g.Peer = &peer
	}
}
