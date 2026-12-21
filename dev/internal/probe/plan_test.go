//go:build smoke

package probe_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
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

	"example.com/backend/dev/internal/profile"
	"github.com/zeromicro/go-zero/core/conf"
)

type target struct {
	ID        string   `json:"id"`
	Package   string   `json:"package"`
	Kind      string   `json:"kind"`
	Peers     []string `json:"peers"`
	Postgres  bool     `json:"postgres"`
	Cache     bool     `json:"cache"`
	Mode      string   `json:"mode"`
	Role      string   `json:"role"`
	JetStream bool     `json:"jetstream"`
	Jobs      bool     `json:"jobs"`
	Once      bool     `json:"once"`
}

type image struct {
	ID     string `json:"id"`
	Ref    string `json:"ref"`
	Digest string `json:"digest"`
	Config string `json:"config"`
}

type peerEvidence struct {
	image
	ConfigHash string   `json:"config_sha256"`
	Checks     []string `json:"checks"`
}

type evidence struct {
	image
	Platform          string                  `json:"platform"`
	ConfigHash        string                  `json:"config_sha256"`
	Exit              int                     `json:"exit"`
	UID               int                     `json:"uid"`
	GID               int                     `json:"gid"`
	Checks            []string                `json:"checks"`
	Peers             map[string]peerEvidence `json:"peers"`
	MigrationManifest string                  `json:"migration_manifest,omitzero"`
	Mode              string                  `json:"mode,omitzero"`
	Role              string                  `json:"role,omitzero"`
}

type process struct {
	image
	Kind, Platform, ImageID, File, Hash, Listen string
	Interval                                    int64
	Postgres, Cache                             bool
	Mode, Role                                  string
	JetStream, Once                             bool
	Observer                                    string            `json:"-"`
	Secrets                                     map[string]string `json:"-"`
	Migration                                   string            `json:"-"`
	MigrationManifest                           string            `json:"-"`
}

type group struct {
	Project, Owner string
	App            process
	Peers          map[string]*process
	Containers     map[string]string
	Starting       bool
	Network        string `json:"-"`
	storeIDs       []string
	sourceRoot     string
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

type imageSet struct {
	dir      string
	refs     map[string]string
	verify   bool
	snapshot bool
}

func (s imageSet) resolve(t *testing.T, role target) (process, map[string]string) {
	id := role.ID
	ref := s.refs[id]
	p := process{image: image{ID: id, Ref: ref}, Kind: role.Kind, Postgres: role.Postgres, Cache: role.Cache,
		Mode: role.Mode, Role: role.Role, JetStream: role.JetStream, Once: role.Once}
	var record struct {
		ID                string `json:"id"`
		ImageID           string `json:"image_id"`
		Local             bool   `json:"local"`
		Digest            string `json:"digest"`
		Manifest          string `json:"manifest"`
		Repository        string `json:"repository"`
		Config            string `json:"config"`
		Platform          string `json:"platform"`
		MigrationManifest string `json:"migration_manifest"`
	}
	dir := filepath.Join(s.dir, "images", id)
	if json.Unmarshal(read(t, filepath.Join(dir, "image.json")), &record) != nil {
		t.Fatalf("%s invalid image record", id)
	}
	if s.verify {
		if record.ID != id || record.Platform != "linux/amd64" || record.Repository == "" || strings.HasPrefix(ref, "-") ||
			!validDigest.MatchString(record.Digest) || !validDigest.MatchString(record.Manifest) || !validDigest.MatchString(record.Config) ||
			ref != record.Repository+"@"+record.Manifest {
			t.Fatalf("%s image evidence does not identify the planned Linux manifest", id)
		}
		p.Digest, p.Config = record.Digest, record.Config
		if p.Postgres {
			if !validDigest.MatchString(record.MigrationManifest) {
				t.Fatal("expected the packaged migration manifest digest")
			}
			p.MigrationManifest = record.MigrationManifest
			p.Migration = filepath.Join(dir, "migration")
		} else if record.MigrationManifest != "" {
			t.Fatal("unexpected migration manifest on a command without PostgreSQL")
		}
	} else if !record.Local || record.ID != id || !validDigest.MatchString(ref) || ref != record.ImageID ||
		!strings.HasPrefix(record.Repository, "local-") || !strings.HasSuffix(record.Repository, "/"+id) {
		t.Fatalf("%s local image reference mismatch", id)
	}
	var img struct {
		ID                    string `json:"Id"`
		Os, Architecture      string
		Config                runtimeConfig
		RepoDigests, RepoTags []string
	}
	require(t, json.Unmarshal([]byte(docker(t, "image", "inspect", "--format", "{{json .}}", ref)), &img))
	p.ImageID, p.Platform = img.ID, img.Os+"/"+img.Architecture
	if !img.Config.valid() || img.Os != "linux" || !validDigest.MatchString(img.ID) {
		t.Fatalf("%s requires a non-root Linux image with the configured /app entrypoint and arguments", id)
	}
	if !s.verify {
		if img.ID != ref || p.Platform != record.Platform || !s.snapshot && !slices.Contains(img.RepoTags, record.Repository+":local") {
			t.Fatalf("%s local image does not match the recorded tag and platform", id)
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
	values, err := profile.DecodeConfig(data)
	require(t, err)
	targets, err := profile.PeerTargets(values)
	require(t, err)
	if !slices.Equal(role.Peers, slices.Sorted(maps.Keys(targets))) {
		t.Fatalf("%s peer configuration does not match the plan", id)
	}
	if p.Mode == "ticker" {
		var config struct{ IntervalMillis int64 }
		require(t, conf.LoadFromYamlBytes(data, &config))
		if config.IntervalMillis < 100 || config.IntervalMillis > 60000 {
			t.Fatal("invalid worker interval")
		}
		p.Interval = config.IntervalMillis
	} else if p.Kind != "worker" {
		var config struct{ ListenOn string }
		require(t, conf.LoadFromYamlBytes(data, &config))
		p.Listen = config.ListenOn
	}
	return p, targets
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
	images := imageSet{verify: action == "verify"}
	var plan []byte
	batch := action == "verify" || action == "runtime"
	switch action {
	case "verify", "runtime":
		if !filepath.IsAbs(arg) {
			t.Fatal("batch verification requires an absolute directory")
		}
		images.dir = arg
		plan = read(t, filepath.Join(arg, "plan.json"))
	case "up", "smoke":
		snapshot := os.Getenv("SMOKE_SNAPSHOT")
		if !filepath.IsAbs(snapshot) {
			t.Fatal("local startup requires an image snapshot")
		}
		images.dir, images.snapshot = snapshot, true
		plan = read(t, filepath.Join(snapshot, "plan.json"))
	case "probe", "down":
		if action == "down" && validID.MatchString(arg) {
			interactive(ctx, t, root, target{ID: arg}, action, images, nil)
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
		if !validID.MatchString(role.ID) || roles[role.ID].ID != "" || !role.valid() {
			t.Fatal("invalid or duplicate smoke target")
		}
		roles[role.ID] = role
	}
	if len(roles) == 0 {
		t.Fatal("empty smoke plan")
	}
	for _, role := range roles {
		for i, id := range role.Peers {
			if role.Kind != "api" || roles[id].Kind != "rpc" || i > 0 && id <= role.Peers[i-1] {
				t.Fatalf("%s requires unique sorted RPC peer IDs", role.ID)
			}
		}
	}
	if action != "down" && action != "probe" {
		if json.Unmarshal(read(t, filepath.Join(images.dir, "refs.json")), &images.refs) != nil || images.refs == nil {
			t.Fatal("invalid image references")
		}
	}
	targets := parsed.Targets
	if !batch {
		if arg == "" && len(targets) == 1 {
			arg = targets[0].ID
		}
		if !strings.Contains(arg, "/") {
			arg += "/" + arg
		}
		role, ok := roles[arg]
		if !ok {
			t.Fatal("unknown target")
		}
		if images.snapshot {
			planned := map[string]bool{}
			for _, member := range ownerCommands(parsed.Targets, role) {
				planned[member.ID] = true
				for _, peer := range member.Peers {
					planned[peer] = true
				}
			}
			if len(images.refs) != len(planned) || len(roles) != len(planned) {
				t.Fatal("local image snapshot does not match the requested group")
			}
			for id := range planned {
				if roles[id].ID != id || images.refs[id] == "" {
					t.Fatal("missing local image in snapshot")
				}
			}
		}
		targets = []target{role}
	}
	visited := map[string]bool{}
	for _, role := range targets {
		require(t, ctx.Err())
		if action == "up" || action == "probe" || action == "down" {
			t.Run(role.ID, func(t *testing.T) {
				interactive(ctx, t, root, role, action, images, roles)
				require(t, ctx.Err())
			})
			continue
		}
		if visited[role.ID] {
			continue
		}
		members := ownerCommands(parsed.Targets, role)
		shared := group{Owner: strings.ToLower(rand.Text())}
		shared.Project = "smoke-" + shared.Owner
		commands := make([]group, len(members))
		for i, member := range members {
			visited[member.ID] = true
			commands[i] = shared
			commands[i].load(t, images, roles, member)
		}
		results := shared.exercise(ctx, t, commands)
		require(t, ctx.Err())
		if batch && !t.Failed() {
			name := "runtime.json"
			if images.verify {
				name = "smoke.json"
			}
			for _, result := range results {
				write(t, filepath.Join(images.dir, "images", result.ID, name), result)
			}
		}
	}
}

func (g *group) exercise(ctx context.Context, t *testing.T, commands []group) []evidence {
	t.Helper()
	t.Logf("%s owner %s", g.Project, g.Owner)
	g.App = commands[0].App
	g.ensureUnused(t)
	defer func() { g.cleanupStores(t) }()
	startBroker := g.stores(t, commands)
	var results []evidence
	for i := range commands {
		require(t, ctx.Err())
		command := &commands[i]
		if command.App.JetStream && startBroker != nil {
			startBroker()
			startBroker = nil
		}
		command.Network = g.Network
		if !t.Run(command.App.ID, func(t *testing.T) {
			t.Run("isolated", func(t *testing.T) {
				t.Cleanup(func() { command.removeProcesses(t) })
				results = append(results, command.verify(ctx, t))
				require(t, ctx.Err())
			})
		}) {
			break
		}
	}
	return results
}

func interactive(ctx context.Context, t *testing.T, root string, role target, action string, images imageSet, roles map[string]target) {
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(root+"\x00"+role.ID)))[:24]
	g := group{Project: "local-" + key, Owner: strings.ToLower(rand.Text())}
	g.App.ID = role.ID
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
		g.load(t, images, roles, role)
		if pg, cache := g.needsStores(); pg || cache {
			t.Fatal("data commands use just smoke for disposable stores or just run with provisioned credentials")
		}
	}
	g.interactive(ctx, t, action, filepath.Join(state, "state.json"))
}

func (g *group) load(t *testing.T, images imageSet, roles map[string]target, role target) {
	owner, command, _ := strings.Cut(role.ID, "/")
	root, ok := strings.CutSuffix(role.Package, "/services/"+owner+"/cmd/"+command)
	if !ok || !filepath.IsLocal(root) {
		t.Fatalf("%s: command package does not match the smoke target", role.ID)
	}
	g.sourceRoot = root
	app, targets := images.resolve(t, role)
	g.App = app
	g.Containers = make(map[string]string)
	g.Peers = make(map[string]*process, len(role.Peers))
	used := map[string]bool{app.Listen: true}
	for _, id := range role.Peers {
		peer, _ := images.resolve(t, roles[id])
		if peer.Listen != targets[id] || used[peer.Listen] || peer.Platform != app.Platform {
			t.Fatalf("%s: %s has a mismatched or ambiguous listener or platform", app.ID, id)
		}
		used[peer.Listen] = true
		g.Peers[id] = &peer
	}
}

func (g group) peerIDs() []string {
	return slices.Sorted(maps.Keys(g.Peers))
}
