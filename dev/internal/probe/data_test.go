//go:build smoke

package probe_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"github.com/zeromicro/go-zero/core/conf"
)

func (g group) needsStores() bool {
	return g.App.Postgres || g.App.Cache || g.Peer != nil && (g.Peer.Postgres || g.Peer.Cache)
}

func (g group) dependency(t *testing.T, user, entrypoint, image string, args ...string) string {
	t.Helper()
	network := g.Network
	if network == "" {
		network = "none"
	}
	create := []string{"create", "--user", user, "--entrypoint", entrypoint, "--network", network,
		"--label", ownerLabel + g.Owner, "--label", "dev.smoke.project=" + g.Project,
		"--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--pids-limit=128", "--memory=256m", "--cpus=1"}
	create = append(create, args...)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	id := run(t, exec.CommandContext(ctx, "docker", create...))
	if !validDigest.MatchString("sha256:" + id) {
		t.Fatal("failed to create disposable data dependency")
	}
	var c struct {
		Config     struct{ User, Image string }
		HostConfig struct {
			NetworkMode                                 string
			PortBindings                                map[string]any
			PublishAllPorts, Privileged, ReadonlyRootfs bool
		}
		Mounts []struct {
			Type, Destination string
			RW                bool
		}
	}
	require(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .}}", id)), &c))
	h := c.HostConfig
	if h.NetworkMode != network || len(h.PortBindings) > 0 || h.PublishAllPorts || h.Privileged || !h.ReadonlyRootfs || c.Config.User != user || c.Config.Image != image {
		t.Fatal("data dependency does not match the isolated profile")
	}
	for _, m := range c.Mounts {
		if m.Type == "volume" && image == probe.PostgresImage && m.Destination == "/var/lib/postgresql" {
			continue
		}
		if m.Type != "bind" || m.RW {
			t.Fatal("unexpected data dependency mount")
		}
	}
	docker(t, "start", id)
	return id
}

func (p *process) secret(t *testing.T, dest, source string) {
	t.Helper()
	if !strings.HasPrefix(dest, "/run/") || filepath.Clean(dest) != dest || strings.ContainsAny(dest, ",\"\r\n") || p.Secrets[dest] != "" && p.Secrets[dest] != source {
		t.Fatal("use distinct clean secret file paths under /run")
	}
	p.Secrets[dest] = source
}

func (g group) provision(t *testing.T, pg, root, owner string, p *process) {
	t.Helper()
	var cfg struct {
		Postgres struct{ Address, Database, User, PasswordFile, CAFile string }
	}
	require(t, conf.LoadFromYamlBytes(read(t, p.File), &cfg))
	c := cfg.Postgres
	if c.Address != "127.0.0.1:5432" || c.Database != owner || c.User != owner+"_app" {
		t.Fatalf("%s: expected the owner's loopback database and application login", p.ID)
	}
	probe.PSQL(t, pg, "postgres", string(read(t, "deploy/postgres.sql")), "-v", "owner="+owner)
	for _, role := range []string{c.User, owner + "_migrator"} {
		password := probe.Password()
		require(t, os.WriteFile(filepath.Join(root, role), password, 0444))
		probe.PSQL(t, pg, "postgres", fmt.Sprintf("ALTER ROLE \"%s\" PASSWORD '%s';", role, password))
	}
	p.secret(t, c.PasswordFile, filepath.Join(root, c.User))
	p.secret(t, c.CAFile, filepath.Join(root, "ca.crt"))
	args := append(g.args(g.Network), "--rm", "--mount", mount(filepath.Join(root, owner+"_migrator"), "/run/migration/password"),
		"--mount", mount(filepath.Join(root, "ca.crt"), "/run/migration/ca.crt"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS="+c.Address)
	if p.Migration == "" {
		job := filepath.Join(root, owner+"-migrate")
		build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-pgo=off", "-o", job, "./dev/migrate")
		build.Env = append(build.Environ(), "GOOS=linux", "GOARCH="+strings.TrimPrefix(p.Platform, "linux/"), "CGO_ENABLED=0")
		run(t, build)
		require(t, os.Chmod(job, 0555))
		sql, err := filepath.Abs(filepath.Join("services", owner, "migrations"))
		require(t, err)
		args = append(args, "--workdir", "/", "--entrypoint", "/migrate", "--mount", mount(job, "/migrate"), "--mount", mount(sql, "/services/"+owner+"/migrations"), p.Ref, owner)
	} else {
		revision := run(t, exec.CommandContext(t.Context(), "git", "rev-parse", "HEAD"))
		manifest := fmt.Sprintf("sha256:%x", sha256.Sum256(read(t, filepath.Join(p.Migration, "manifest.json"))))
		if manifest != p.MigrationManifest {
			t.Fatal("migration manifest changed after packaging")
		}
		args = append(args, "--workdir", "/release", "--entrypoint", "/release/migrate", "--mount", mount(p.Migration, "/release"), p.Ref, owner, "--release", revision, p.Digest, manifest)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil || !regexp.MustCompile("^applied=[1-9][0-9]*\n$").Match(output) {
		t.Fatalf("%s migration job failed to install a new schema", p.ID)
	}
	probe.PSQL(t, pg, "postgres", fmt.Sprintf("GRANT CONNECT ON DATABASE \"%s\" TO \"%s\";", owner, c.User))
	t.Logf("%s isolated PostgreSQL %s", p.ID, bytes.TrimSpace(output))
}

func (g group) valkey(t *testing.T, root string, roles []*process) {
	t.Helper()
	acl := "user default off\n"
	passwords := map[string][]byte{}
	for _, p := range roles {
		if !p.Cache {
			continue
		}
		owner, _, _ := strings.Cut(p.ID, "/")
		var cfg struct {
			Cache struct{ Address, User, PasswordFile, CAFile string }
		}
		require(t, conf.LoadFromYamlBytes(read(t, p.File), &cfg))
		c := cfg.Cache
		if c.User != owner+"_display" || c.Address != "127.0.0.1:6380" {
			t.Fatalf("%s: expected the owner's loopback display ACL", p.ID)
		}
		password := probe.Password()
		passwords[owner] = password
		acl += strings.TrimPrefix(probe.DisplayACL(owner, password), "user default off\n")
		path := filepath.Join(root, c.User)
		require(t, os.WriteFile(path, password, 0444))
		p.secret(t, c.PasswordFile, path)
		p.secret(t, c.CAFile, filepath.Join(root, "ca.crt"))
	}
	dir := filepath.Join(root, "valkey")
	require(t, os.WriteFile(filepath.Join(dir, "users.acl"), []byte(acl), 0444))
	confPath, err := filepath.Abs("deploy/valkey.conf")
	require(t, err)
	id := g.dependency(t, "999:1000", "valkey-server", probe.ValkeyImage,
		"--label", "dev.smoke.role=valkey", "--mount", mount(dir, "/server"), "--mount", mount(confPath, "/valkey.conf"), "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", probe.ValkeyImage, "/valkey.conf")
	for owner, password := range passwords {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		key := "local:" + owner + ":display:smoke"
		for {
			cmd := exec.CommandContext(ctx, "docker", "exec", "-i", id, "valkey-cli", "--tls", "--cacert", "/server/ca.crt", "-p", "6380", "--raw")
			cmd.Stdin = strings.NewReader(fmt.Sprintf("AUTH %s_display %s\nSET %s value PX 5000\nGET %s\nDEL %s\n", owner, password, key, key, key))
			got, err := cmd.CombinedOutput()
			if err == nil && string(got) == "OK\nOK\nvalue\n1\n" {
				break
			}
			if ctx.Err() != nil || docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
				cancel()
				t.Fatal("Valkey TLS, ACL or expiry control failed")
			}
			time.Sleep(50 * time.Millisecond)
		}
		cancel()
		t.Logf("%s isolated Valkey ready", owner)
	}
}

func (g *group) stores(t *testing.T) []string {
	t.Helper()
	if !g.needsStores() {
		return nil
	}
	if !strings.HasPrefix(docker(t, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"), "unix://") {
		t.Fatal("disposable data smoke requires a local Docker socket")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	require(t, err)
	roles := []*process{&g.App}
	if g.Peer != nil {
		roles = append(roles, g.Peer)
	}
	pg, cache := false, false
	for _, p := range roles {
		p.Secrets = map[string]string{}
		pg = pg || p.Postgres
		cache = cache || p.Cache
	}
	var servers, checks []string
	image := probe.ValkeyImage
	if pg {
		servers = append(servers, "postgres")
		image = probe.PostgresImage
	}
	if cache {
		servers = append(servers, "valkey")
	}
	ca := probe.IssueTLS(t, root, servers...)
	require(t, os.WriteFile(filepath.Join(root, "ca.crt"), ca, 0444))
	g.Network = "container:" + g.dependency(t, "65532:65532", "sleep", image, image, "3600")
	if pg {
		server := filepath.Join(root, "postgres")
		require(t, os.WriteFile(filepath.Join(server, "password"), probe.Password(), 0444))
		require(t, os.WriteFile(filepath.Join(server, "pg_hba.conf"), []byte(probe.HostAuthentication), 0444))
		id := g.dependency(t, "999:999", "bash", probe.PostgresImage, "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--tmpfs", "/var/run/postgresql:rw,noexec,nosuid,uid=999,gid=999,mode=0700",
			"--label", "dev.smoke.role=postgres", "--mount", mount(server, "/server"), "-e", "POSTGRES_PASSWORD_FILE=/server/password", probe.PostgresImage, "-euc", probe.PostgresStartup)
		probe.WaitPostgres(t, id)
		for _, p := range roles {
			if p.Postgres {
				owner, _, _ := strings.Cut(p.ID, "/")
				g.provision(t, id, root, owner, p)
			}
		}
		checks = append(checks, "postgres-migration")
	}
	if cache {
		g.valkey(t, root, roles)
		checks = append(checks, "valkey-acl")
	}
	return checks
}
