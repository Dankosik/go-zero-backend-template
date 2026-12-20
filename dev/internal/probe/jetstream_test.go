//go:build smoke

package probe_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/testkit/mtls"
	"example.com/backend/internal/probe"
	"github.com/zeromicro/go-zero/core/conf"
)

func (g *group) broker(t *testing.T, root string, commands []*process) {
	t.Helper()
	arch := strings.TrimPrefix(g.App.Platform, "linux/")
	run(t, exec.CommandContext(t.Context(), "bash", "dev/tools.sh", "messaging-linux", arch))
	bin, err := filepath.Abs(".tools/bin/linux-" + arch)
	require(t, err)
	server := filepath.Join(root, "nats")
	require(t, os.CopyFS(server, os.DirFS("deploy/nats/smoke")))
	certs := filepath.Join(root, "broker-certs")
	require(t, os.Mkdir(certs, 0700))
	roles := []string{"js_provisioner"}
	validUser := regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
	for _, p := range commands {
		if !p.JetStream {
			continue
		}
		var cfg struct {
			JetStream struct{ URL, CAFile, CertFile, KeyFile, InboxPrefix string }
		}
		require(t, conf.LoadFromYamlBytes(read(t, p.File), &cfg))
		c := cfg.JetStream
		user, ok := strings.CutPrefix(c.InboxPrefix, "_INBOX.")
		if !ok || !validUser.MatchString(user) || user == "js_provisioner" || c.URL != "tls://127.0.0.1:4222" {
			t.Fatalf("%s: expected a loopback JetStream server and runtime reply prefix", p.ID)
		}
		roles = append(roles, user)
		p.secret(t, c.CAFile, filepath.Join(certs, "ca.pem"))
		p.secret(t, c.CertFile, filepath.Join(certs, user+".pem"))
		p.secret(t, c.KeyFile, filepath.Join(certs, user+".key"))
		owner, command, _ := strings.Cut(p.ID, "/")
		observer, err := os.ReadFile(filepath.Join("services", owner, "smoke", command, "observer"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		require(t, err)
		name := strings.TrimSpace(string(observer))
		if !validUser.MatchString(name) || name == "js_provisioner" {
			t.Fatalf("%s: invalid smoke observer identity", p.ID)
		}
		roles = append(roles, name)
		p.Observer = filepath.Join(root, "observer", name)
	}
	slices.Sort(roles)
	require(t, mtls.Write(certs, slices.Compact(roles)...))
	files, err := os.ReadDir(certs)
	require(t, err)
	for _, file := range files {
		path := filepath.Join(certs, file.Name())
		require(t, os.Chmod(path, 0444))
		if file.Name() == "ca.pem" || strings.HasPrefix(file.Name(), "server.") {
			require(t, os.WriteFile(filepath.Join(server, file.Name()), read(t, path), 0444))
		}
	}
	for _, p := range commands {
		if p.Observer != "" {
			require(t, os.MkdirAll(p.Observer, 0755))
			for _, name := range []string{"ca.pem", filepath.Base(p.Observer) + ".pem", filepath.Base(p.Observer) + ".key"} {
				require(t, os.WriteFile(filepath.Join(p.Observer, name), read(t, filepath.Join(certs, name)), 0444))
			}
		}
	}
	id := g.dependency(t, "65532:65532", "/nats-server", []string{
		"--label", "dev.smoke.role=nats", "--mount", mount(server, "/server"), "--workdir", "/server",
		"--mount", mount(filepath.Join(bin, "nats-server"), "/nats-server"),
		"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "-e", "NATS_PORT=4222", "-e", "NATS_STORE=/tmp/store",
	}, probe.PostgresImage, "-c", "nats.conf", "--ports_file_dir", "/tmp")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for exec.CommandContext(ctx, "docker", "exec", id, "test", "-s", "/tmp/nats-server_1.ports").Run() != nil {
		if ctx.Err() != nil || docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
			t.Fatal("JetStream startup failed")
		}
		time.Sleep(50 * time.Millisecond)
	}
	provision := func(file string, args ...string) {
		t.Helper()
		flags := append(g.args("create", g.Network), "--label", "dev.smoke.role=provision", "--entrypoint", "/nats", "--mount", mount(filepath.Join(bin, "nats"), "/nats"),
			"--mount", mount(file, "/resource.json"), "--mount", mount(filepath.Join(certs, "ca.pem"), "/ca.pem"),
			"--mount", mount(filepath.Join(certs, "js_provisioner.pem"), "/client.pem"),
			"--mount", mount(filepath.Join(certs, "js_provisioner.key"), "/client.key"),
			"-e", "HOME=/tmp", "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", g.App.Ref,
			"--no-context", "--server", "tls://127.0.0.1:4222", "--tlscert", "/client.pem",
			"--tlskey", "/client.key", "--tlsca", "/ca.pem", "--inbox-prefix", "_INBOX.js_provisioner")
		runJob(t, 20*time.Second, append(append(flags, args...), "--config=/resource.json"))
	}
	streams, err := filepath.Glob(filepath.Join(server, "streams", "*.json"))
	require(t, err)
	if len(streams) == 0 {
		t.Fatal("expected JetStream smoke stream definitions")
	}
	for _, stream := range streams {
		provision(stream, "stream", "add")
	}
	consumers, err := filepath.Glob(filepath.Join(server, "consumers", "*", "*.json"))
	require(t, err)
	for _, consumer := range consumers {
		provision(consumer, "consumer", "add", filepath.Base(filepath.Dir(consumer)))
	}
}
