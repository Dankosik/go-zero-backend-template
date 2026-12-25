//go:build integration

package adoption_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"golang.org/x/mod/modfile"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const pgImage = probe.PostgresImage

var standardShutdownPhases = []string{
	"stopping",
	"users_done acquired=0",
	"postgres_closed",
	"trust_closed",
	"logger_closing",
}

type lab struct {
	root, checkout, scratch, arch, network, pg, runtime, app, configPath string
	extension                                                            string
}

type composition struct {
	Postgres bool
	Cache    bool
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	check(t, err)
	return b
}

func write(t *testing.T, name string, b []byte) {
	t.Helper()
	check(t, os.MkdirAll(filepath.Dir(name), 0o755))
	check(t, os.WriteFile(name, b, 0o644))
}

func isolatedEnv(extra ...string) []string {
	env := append(os.Environ(),
		"GOWORK=off",
		"GOPROXY=off",
		"GOENV=off",
		"GOFLAGS=",
		"GOTOOLCHAIN=local",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_CONFIG_NOSYSTEM=1",
	)
	return append(env, extra...)
}

func run(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	return runEnv(t, dir, nil, name, args...)
}

func runEnv(t *testing.T, dir string, extraEnv []string, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	cmd.Env = isolatedEnv(extraEnv...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		label := name
		if len(args) > 0 {
			label += " " + strings.Join(args, " ")
		}
		t.Fatalf("%s: %v\n%s", label, err, stderr.Bytes())
	}
	return strings.TrimSpace(string(out))
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	return run(t, "", "docker", args...)
}

func assertLogsRedacted(t *testing.T, logs string, forbidden ...string) {
	t.Helper()
	for _, secret := range forbidden {
		if secret == "" {
			t.Fatal("empty forbidden secret in redaction check")
		}
		if strings.Contains(logs, secret) {
			t.Fatal("sensitive value leaked in process logs")
		}
	}
}

func assertShutdownPhases(t *testing.T, logs, service string, want ...string) {
	t.Helper()
	prefix := service + " phase="
	var got []string
	for line := range strings.Lines(logs) {
		if phase, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			got = append(got, phase)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("unexpected %s shutdown phases: got %v, want %v", service, got, want)
	}
}

type hostProcConfig struct {
	dir       string
	env       []string
	waitDelay time.Duration
	readyURL  string
	client    *http.Client
	forbidden []string
}

func startHostProc(t *testing.T, cfg hostProcConfig, binary string, args ...string) *probe.Process {
	t.Helper()
	p := probe.StartProcess(t, probe.ProcessConfig{
		Dir:       cfg.dir,
		Env:       cfg.env,
		WaitDelay: cmp.Or(cfg.waitDelay, 10*time.Second),
	}, binary, args...)
	if cfg.readyURL == "" {
		return p
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pending := errors.New("process not ready")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-p.Done():
			return struct{}{}, backoff.Permanent(errors.New("process exited before becoming ready"))
		default:
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.readyURL+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if cfg.client != nil {
			resp, err := cfg.client.Do(req)
			if err != nil {
				return struct{}{}, err
			}
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}
		res := probe.Send(req, 65536)
		if res.Err != nil {
			return struct{}{}, res.Err
		}
		if res.Status == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		logs := p.Output()
		assertLogsRedacted(t, logs, cfg.forbidden...)
		t.Fatalf("%s did not become ready: %v\n%s", filepath.Base(binary), err, logs)
	}
	return p
}

func stopHostProc(t *testing.T, p *probe.Process, name string, forbidden ...string) string {
	t.Helper()
	err := p.Stop()
	logs := p.Output()
	assertLogsRedacted(t, logs, forbidden...)
	if err != nil {
		t.Fatalf("%s did not drain cleanly: %v\n%s", name, err, logs)
	}
	return logs
}

func regenerateAPIBindings(t *testing.T, productDir, serviceRel, apiFile string) {
	t.Helper()
	stage, err := filepath.EvalSymlinks(t.TempDir())
	check(t, err)
	spec := read(t, filepath.Join(productDir, serviceRel, apiFile))
	write(t, filepath.Join(stage, serviceRel, apiFile), spec)

	parsed, err := modfile.Parse("go.mod", read(t, filepath.Join(productDir, "go.mod")), nil)
	check(t, err)
	stageMod := &modfile.File{}
	check(t, stageMod.AddModuleStmt(parsed.Module.Mod.Path))
	if parsed.Go != nil {
		check(t, stageMod.AddGoStmt(parsed.Go.Version))
	}
	formatted, err := stageMod.Format()
	check(t, err)
	write(t, filepath.Join(stage, "go.mod"), formatted)
	run(t, stage, "go", "work", "init", ".")
	runEnv(t, stage, []string{
		"HOME=" + stage,
		"TMPDIR=" + stage,
		"GOWORK=" + filepath.Join(stage, "go.work"),
	}, "goctl", "api", "go", "--api", filepath.Join(serviceRel, apiFile), "--dir", serviceRel)

	for _, rel := range []string{"internal/handler/routes.go", "internal/types/types.go"} {
		write(t, filepath.Join(productDir, serviceRel, rel), read(t, filepath.Join(stage, serviceRel, rel)))
	}
}

type adoptedCommandSpec struct {
	name            string
	pkg             string
	reqMods         []string
	forbidMods      []string
	forbidPkgs      []string
	forbidExactPkgs []string
}

func rejectPathOrSubtree(t *testing.T, paths adoptiontest.Paths, bad string) {
	t.Helper()
	if strings.HasSuffix(bad, "/") {
		paths.Reject(t, bad)
		return
	}
	paths.Reject(t, bad, bad+"/")
}

func verifyAdoptedCommands(t *testing.T, dir, binDir string, specs []adoptedCommandSpec) {
	t.Helper()
	for _, tc := range specs {
		deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", tc.pkg)))
		deps.Reject(t, "example.com/backend", "example.com/backend/")
		deps.Reject(t, tc.forbidExactPkgs...)
		for _, bad := range tc.forbidPkgs {
			rejectPathOrSubtree(t, deps, bad)
		}
		for _, bad := range tc.forbidMods {
			rejectPathOrSubtree(t, deps, bad)
		}
		outBin := filepath.Join(binDir, tc.name)
		run(t, dir, "go", "build", "-mod=readonly", "-o", outBin, tc.pkg)
		info := adoptiontest.Binary(t, outBin)
		for _, want := range tc.reqMods {
			if !info.Has(want) {
				t.Fatalf("%s missing required module %s", tc.name, want)
			}
		}
		for _, bad := range tc.forbidMods {
			info.Reject(t, bad)
		}
	}
}

func assertMigrationPlan(t *testing.T, dir, bin string, wantRoles []string, wantRiver bool) {
	t.Helper()
	raw := strings.TrimSpace(run(t, dir, bin, "--plan"))
	var plan migrate.Profile
	if err := json.Unmarshal([]byte(raw), &plan, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("%s --plan invalid JSON %q: %v", bin, raw, err)
	}
	if !slices.Equal(plan.Roles, wantRoles) {
		t.Fatalf("%s --plan roles = %v, want %v (%s)", bin, plan.Roles, wantRoles, raw)
	}
	if wantRiver {
		if plan.River == nil || plan.River.Line != "main" || plan.River.Target < 1 {
			t.Fatalf("%s --plan = %s, want main river target", bin, raw)
		}
		return
	}
	if plan.River != nil {
		t.Fatalf("%s --plan = %s, want no river target", bin, raw)
	}
}

func requiredModuleVersion(t *testing.T, goModPath, modPath string) string {
	t.Helper()
	f, err := modfile.Parse(goModPath, read(t, goModPath), nil)
	check(t, err)
	for _, req := range f.Require {
		if req.Mod.Path == modPath {
			return req.Mod.Version
		}
	}
	t.Fatalf("module %s not found in %s", modPath, goModPath)
	return ""
}

func (l *lab) secrets(t *testing.T, owner string, c composition) {
	t.Helper()
	var servers []string
	if owner == "notes" {
		servers = append(servers, "valkey")
	}
	if c.Postgres {
		servers = append(servers, "postgres")
		for _, who := range []string{"postgres", owner + "_app", owner + "_migrator", "neighbor_app", "neighbor_migrator"} {
			password := probe.Password()
			write(t, l.scratch+"/probe/"+who, password)
			switch who {
			case owner + "_app", owner + "_migrator", "postgres":
				write(t, l.scratch+"/"+who+"/password", password)
			}
		}
	}
	crt := probe.IssueTLS(t, l.scratch, servers...)
	write(t, l.scratch+"/probe/ca.crt", crt)
	write(t, l.scratch+"/"+owner+"_app/ca.crt", crt)
	if c.Postgres {
		write(t, l.scratch+"/"+owner+"_migrator/ca.crt", crt)
	}
	write(t, l.scratch+"/probe/other.crt", probe.IssueTLS(t, l.scratch))
}

func bind(src, dst string) string {
	return "type=bind,src=" + src + ",dst=" + dst + ",readonly"
}

var idPattern = regexp.MustCompile("^[a-f0-9]{64}$")

func (l *lab) start(t *testing.T, uid, entry string, options []string, image string, args ...string) string {
	t.Helper()
	id := l.create(t, uid, entry, options, image, args...)
	docker(t, "start", id)
	return id
}

func (l *lab) create(t *testing.T, uid, entry string, options []string, image string, args ...string) string {
	t.Helper()
	network := "none"
	if l.network != "" {
		network = "container:" + l.network
	}
	create := []string{"create", "--network", network, "--user", uid, "--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only", "--entrypoint", entry}
	create = append(create, options...)
	create = append(create, image)
	id := docker(t, append(create, args...)...)
	if !idPattern.MatchString(id) {
		t.Fatal("missing container id")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 20*time.Second)
		defer cancel()
		if err := exec.CommandContext(ctx, "docker", "rm", "-fv", id).Run(); err != nil {
			t.Errorf("remove owned container %s: %v", id, err)
		}
	})
	var state struct {
		Config     struct{ User string }
		HostConfig struct {
			NetworkMode                                 string
			PortBindings                                map[string]any
			PublishAllPorts, Privileged, ReadonlyRootfs bool
		}
		Mounts []struct {
			Type, Source, Destination string
			RW                        bool
		}
	}
	check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .}}", id)), &state))
	hc := state.HostConfig
	if hc.NetworkMode != network || len(hc.PortBindings) > 0 || hc.PublishAllPorts || hc.Privileged || !hc.ReadonlyRootfs || state.Config.User != uid {
		t.Fatal("unexpected data namespace or privileges")
	}
	for _, m := range state.Mounts {
		if entry == "/case" && m.Type == "bind" && m.Destination == "/grant" && m.Source == l.scratch+"/notes_app/access" && m.RW {
			continue
		}
		if m.Type == "volume" && image == pgImage && m.Destination == "/var/lib/postgresql" {
			continue
		}
		if m.Type != "bind" || m.RW || !strings.HasPrefix(m.Source, l.scratch+"/") && !strings.HasPrefix(m.Source, l.checkout+"/") {
			t.Fatalf("unexpected mount at %s", m.Destination)
		}
	}
	return id
}

func waitOutput(ctx context.Context, id string) (string, []byte, error) {
	status, err := exec.CommandContext(ctx, "docker", "wait", id).Output()
	if err != nil {
		return "", nil, fmt.Errorf("docker wait: %w", err)
	}
	logs, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	if err != nil {
		return "", nil, fmt.Errorf("docker logs: %w", err)
	}
	if bytes.Contains(logs, []byte(probe.Marker)) {
		return "", nil, errors.New("sensitive marker in process output")
	}
	return strings.TrimSpace(string(status)), logs, nil
}

func expectExit(t *testing.T, id string, code int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	status, out, err := waitOutput(ctx, id)
	check(t, err)
	if status != strconv.Itoa(code) {
		info := "unspecified"
		if token := strings.TrimSpace(string(out)); migrationOutcome.MatchString(token) {
			info = token
		}
		t.Fatalf("expected exit %d, got %s (%s)", code, status, info)
	}
	return strings.TrimSpace(string(out))
}

func (l *lab) psql(t *testing.T, database, sql string, opts ...string) string {
	t.Helper()
	return probe.PSQL(t, l.pg, database, sql, opts...)
}

func (l *lab) startPostgres(t *testing.T, owner string) {
	t.Helper()
	write(t, l.scratch+"/postgres/pg_hba.conf", []byte(probe.HostAuthentication))
	l.network = l.start(t, "65532:65532", "sleep", nil, pgImage, "infinity")
	l.pg = l.start(t, "999:999", "bash", []string{
		"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--tmpfs", "/var/run/postgresql:rw,noexec,nosuid,uid=999,gid=999,mode=0700",
		"--mount", bind(l.scratch+"/postgres", "/server"), "-e", "POSTGRES_PASSWORD_FILE=/server/password",
	}, pgImage,
		"-euc", probe.PostgresStartup)
	probe.WaitPostgres(t, l.pg)
	sql := string(read(t, l.checkout+"/deploy/postgres.sql"))
	for _, owner := range []string{owner, "neighbor"} {
		l.psql(t, "postgres", sql, "-v", "owner="+owner)
		for _, role := range []string{owner + "_app", owner + "_migrator"} {
			password := read(t, l.scratch+"/probe/"+role)
			l.psql(t, "postgres", fmt.Sprintf("ALTER ROLE %s PASSWORD '%s';", role, password))
		}
	}
	l.psql(t, "postgres", "GRANT CONNECT ON DATABASE neighbor TO neighbor_app;")
}
