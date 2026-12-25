//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

var (
	distrolessPattern = regexp.MustCompile("(?m)^FROM (gcr.io/distroless/static-[^@ ]+@sha256:[a-f0-9]{64})$")
	migrationOutcome  = regexp.MustCompile("^(postgres_config|postgres_target|migration_(usage|sources|timeout|failed|history|postconditions|bundle|session)|applied=[0-9]+)$")
)

var probeCache struct {
	once sync.Once
	dir  string
	bin  string
	err  error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if probeCache.dir != "" {
		_ = os.RemoveAll(probeCache.dir)
	}
	os.Exit(code)
}

func newLab(t *testing.T) *lab {
	t.Helper()
	root, err := filepath.Abs("../..")
	check(t, err)
	if !strings.HasPrefix(docker(t, "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"), "unix://") {
		t.Fatal("data verification requires a local Docker socket")
	}
	arch := docker(t, "version", "--format", "{{.Server.Arch}}")
	if arch != "amd64" && arch != "arm64" {
		t.Fatal("expected linux/amd64 or linux/arm64")
	}
	base := distrolessPattern.FindSubmatch(read(t, root+"/build/Dockerfile"))
	if base == nil {
		t.Fatal("missing pinned static runtime")
	}
	return &lab{root: root, checkout: t.TempDir(), scratch: t.TempDir(), arch: arch, runtime: string(base[1])}
}

func compileProbe(root, arch string) (string, string, error) {
	dir, err := os.MkdirTemp("", "adoption-case-*")
	if err != nil {
		return "", "", err
	}
	bin := filepath.Join(dir, "case")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-mod=readonly", "-buildvcs=false", "-trimpath", "-pgo=off",
		"-c", "-tags=integration", "-o", bin, "./tests/integration/testdata/probe")
	cmd.Dir = root
	cmd.Env = isolatedEnv("GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		return dir, "", fmt.Errorf("compile probe: %w\n%s", err, out)
	}
	return dir, bin, nil
}

func (l *lab) prepareCase(t *testing.T) {
	t.Helper()
	probeCache.once.Do(func() {
		probeCache.dir, probeCache.bin, probeCache.err = compileProbe(l.root, l.arch)
	})
	if probeCache.err != nil {
		t.Fatal(probeCache.err)
	}
	dst := l.scratch + "/case"
	if err := os.Link(probeCache.bin, dst); err != nil {
		write(t, dst, read(t, probeCache.bin))
		check(t, os.Chmod(dst, 0o755))
	}
}

func (l *lab) compile(t *testing.T, dir, output string, args ...string) {
	t.Helper()
	flags := []string{args[0], "-mod=readonly", "-buildvcs=false", "-trimpath", "-pgo=off", "-o", output}
	cmd := exec.CommandContext(t.Context(), "go", append(flags, args[1:]...)...)
	cmd.Dir = dir
	cmd.Env = isolatedEnv("GOOS=linux", "GOARCH="+l.arch, "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("compile %s: %v\n%s", args, err, out)
	}
}

func (l *lab) migrate(t *testing.T, owner, expect string) {
	t.Helper()
	service := l.checkout + "/examples/" + owner
	options := []string{
		"--workdir", "/service", "--mount", bind(l.scratch+"/migrate", "/migrate"),
		"--mount", bind(l.scratch+"/"+owner+"_migrator", "/run/migration"),
		"--mount", bind(service+"/migrations", "/service/migrations"),
		"--mount", bind(service+"/verify.sql", "/service/verify.sql"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=127.0.0.1:5432",
	}
	if l.extension != "" {
		for _, file := range []string{"migrations", "verify.sql"} {
			path := "/" + l.extension + "/" + file
			options = append(options, "--mount", bind(service+path, "/service"+path))
		}
	}
	id := l.start(t, "65532:65532", "/migrate", options, l.runtime)
	code := 0
	if !strings.HasPrefix(expect, "applied=") {
		code = 1
	}
	if got := expectExit(t, id, code); got != expect {
		if !migrationOutcome.MatchString(got) {
			got = "unexpected output"
		}
		t.Fatalf("expected migration outcome %s, got %s", expect, got)
	}
}

func (l *lab) serve(t *testing.T) string {
	t.Helper()
	id := l.prepareService(t, l.configPath)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareService(t *testing.T, configPath string, options ...string) string {
	t.Helper()
	return l.create(t, "65532:65532", "/app", append(options, "--mount", bind(l.scratch+"/notes_app", "/run/notes"),
		"--mount", bind(l.app, "/app"), "--mount", bind(configPath, "/config/service.yaml")), l.runtime, "-f", "/config/service.yaml")
}

func (l *lab) another(t *testing.T, port string, fault bool) string {
	t.Helper()
	id := l.prepareReplica(t, port, fault)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareReplica(t *testing.T, port string, fault bool) string {
	t.Helper()
	cfg := readNotesConfig(t, l.configPath)
	cfg.ListenOn = "127.0.0.1:" + port
	if fault {
		if cfg.Postgres == nil {
			t.Fatal("fault replica requires Postgres config")
		}
		cfg.Postgres.Address = "127.0.0.1:55432"
		cfg.Postgres.MaxConns = 1
	}
	path := l.scratch + "/" + port + ".yaml"
	writeNotesConfig(t, path, cfg)
	return l.prepareService(t, path)
}

func stop(t *testing.T, id string) string {
	t.Helper()
	docker(t, "stop", "--time", "8", id)
	return expectExit(t, id, 0)
}

type probeSpec struct {
	binary       string
	mounts       []string
	skipProbeDir bool
	timeout      time.Duration
	subtests     []string
}

type probeOption func(*lab, *probeSpec)

func withRepoBinary() probeOption {
	return func(l *lab, s *probeSpec) {
		s.binary = l.scratch + "/repository"
	}
}

func withHosts() probeOption {
	return func(l *lab, s *probeSpec) {
		s.mounts = append(s.mounts, "--mount", bind(l.scratch+"/hosts", "/etc/hosts"))
	}
}

func withAccessGrant() probeOption {
	return func(l *lab, s *probeSpec) {
		s.mounts = append(s.mounts, "--mount", "type=bind,src="+l.scratch+"/notes_app/access,dst=/grant")
	}
}

func withPID() probeOption {
	return func(l *lab, s *probeSpec) {
		s.mounts = append(s.mounts, "--pid", "container:"+l.network)
	}
}

func withSubtests(names ...string) probeOption {
	return func(_ *lab, s *probeSpec) {
		s.subtests = append(s.subtests, names...)
	}
}

func withTimeout(d time.Duration) probeOption {
	return func(_ *lab, s *probeSpec) {
		s.timeout = d
	}
}

func withExtraMounts(mounts ...string) probeOption {
	return func(_ *lab, s *probeSpec) {
		s.mounts = append(s.mounts, mounts...)
	}
}

func withoutProbeMount() probeOption {
	return func(_ *lab, s *probeSpec) {
		s.skipProbeDir = true
	}
}

func (l *lab) buildProbeSpec(opts ...probeOption) probeSpec {
	spec := probeSpec{
		binary:  l.scratch + "/case",
		timeout: 45 * time.Second,
	}
	for _, opt := range opts {
		opt(l, &spec)
	}
	return spec
}

func (l *lab) probe(t *testing.T, name string, opts ...probeOption) string {
	t.Helper()
	spec := l.buildProbeSpec(opts...)
	id := l.createProbe(t, name, spec)
	docker(t, "start", id)
	return result(t, id, name, spec.subtests...)
}

func (l *lab) startProbe(t *testing.T, name string, opts ...probeOption) string {
	t.Helper()
	id := l.prepareProbe(t, name, opts...)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareProbe(t *testing.T, name string, opts ...probeOption) string {
	t.Helper()
	spec := l.buildProbeSpec(opts...)
	if len(spec.subtests) > 0 {
		t.Fatal("withSubtests is only supported by probe()")
	}
	return l.createProbe(t, name, spec)
}

func (l *lab) createProbe(t *testing.T, name string, spec probeSpec) string {
	t.Helper()
	mounts := []string{"--mount", bind(spec.binary, "/case")}
	if !spec.skipProbeDir {
		mounts = append(mounts, "--mount", bind(l.scratch+"/probe", "/run/probe"))
	}
	mounts = append(mounts, spec.mounts...)
	return l.create(t, "65532:65532", "/case", mounts, l.runtime,
		"-test.v=test2json", "-test.timeout="+spec.timeout.String(), "-test.run=^"+name+"$")
}

func result(t *testing.T, id, name string, subtests ...string) string {
	t.Helper()
	out, logs, err := waitOutput(t.Context(), id)
	check(t, err)
	var runErr error
	if out != "0" {
		runErr = fmt.Errorf("probe exit status %s", out)
	}
	cmd := exec.CommandContext(t.Context(), "go", "tool", "test2json", "-p", "probe")
	cmd.Stdin = bytes.NewReader(logs)
	cmd.Env = isolatedEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("convert isolated probe %s output with test2json: %v\nstderr:\n%s\nlogs:\n%s", name, err, stderr.String(), logs)
	}
	want := make([]adoptiontest.RequiredTest, 0, 1+len(subtests))
	want = append(want, adoptiontest.RequiredTest{Package: "probe", Test: name})
	for _, sub := range subtests {
		want = append(want, adoptiontest.RequiredTest{Package: "probe", Test: name + "/" + sub})
	}
	if _, err := adoptiontest.VerifyGoTestResult(stdout.Bytes(), stderr.Bytes(), runErr, want...); err != nil {
		t.Fatalf("required isolated probe %s failed: %v\n%s", name, err, logs)
	}
	return string(logs)
}

func (l *lab) disconnect(t *testing.T, name string) {
	t.Helper()
	app := l.prepareReplica(t, "8084", true)
	probeID := l.startProbe(t, name)
	waitLog(t, probeID, "database endpoint ready")
	docker(t, "start", app)
	result(t, probeID, name)
	stop(t, app)
}

func TestData(t *testing.T) {
	l := newLab(t)
	l.prepare(t)
	l.configure(t, composition{Postgres: true})
	l.startPostgres(t, "notes")
	if !t.Run("bootstrap", func(t *testing.T) {
		l.psql(t, "notes", "GRANT CONNECT ON DATABASE notes TO notes_app;")
		expectExit(t, l.serve(t), 1)
		l.psql(t, "notes", "REVOKE CONNECT ON DATABASE notes FROM notes_app;")
		if l.psql(t, "notes", "SELECT to_regclass('app.note') IS NULL AND to_regclass('migrations.goose_db_version') IS NULL;") != "t" {
			t.Fatal("API performed DDL")
		}
		l.psql(t, "notes", "GRANT TEMP ON DATABASE notes TO notes_migrator;")
		l.migrate(t, "notes", "postgres_target")
		if l.psql(t, "notes", "SELECT to_regclass('app.note') IS NULL AND to_regclass('migrations.goose_db_version') IS NULL;") != "t" {
			t.Fatal("rejected migration session modified database")
		}
		l.psql(t, "notes", "REVOKE TEMP ON DATABASE notes FROM notes_migrator;")
		edit := l.checkout + "/examples/notes/migrations/00002_edits.sql"
		check(t, os.Rename(edit, l.scratch+"/edits.sql"))
		l.migrate(t, "notes", "applied=1")
		l.migrate(t, "notes", "applied=0")
		check(t, os.Rename(l.scratch+"/edits.sql", edit))
		l.migrate(t, "notes", "applied=1")
		l.migrate(t, "notes", "applied=0")
		l.psql(t, "notes", "GRANT CONNECT ON DATABASE notes TO notes_app; INSERT INTO app.note(space_id,id,title) VALUES (1,1,'first'),(1,2,'second'),(2,1,'private');")
		bad := l.scratch + "/extra.yaml"
		write(t, bad, append(read(t, l.configPath), []byte("\n---\nProfile: local\n")...))
		id := l.prepareService(t, bad)
		docker(t, "start", id)
		expectExit(t, id, 1)
	}) {
		return
	}
	if !t.Run("roles", func(t *testing.T) { l.probe(t, "TestRoles") }) {
		return
	}
	write(t, l.scratch+"/hosts", []byte("127.0.0.1 postgres.test other.test\n"))
	t.Run("sessions", func(t *testing.T) { l.probe(t, "TestSessions", withHosts()) })
	t.Run("rollback", func(t *testing.T) {
		l.probe(t, "TestRollback", withRepoBinary(), withSubtests("panic", "cancel", "cancel_after_acquire", "cancel_after_write", "stale", "update", "timeout", "aborted"))
	})
	api := l.serve(t)
	t.Run("readiness", func(t *testing.T) { l.probe(t, "TestReadiness") })
	second := l.another(t, "8083", false)
	t.Run("edits", func(t *testing.T) { l.probe(t, "TestEdits") })
	t.Run("input", func(t *testing.T) { l.probe(t, "TestInput") })
	t.Run("cancel", func(t *testing.T) {
		l.probe(t, "TestCancelEdit")
		for line := range strings.Lines(docker(t, "logs", api)) {
			var event struct {
				Phase   string `json:"phase"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Phase == "write" && event.Outcome == "canceled" {
				return
			}
		}
		t.Fatal("cancellation did not reach the blocked SQL write")
	})
	write(t, l.scratch+"/notes_app/access", []byte("deny"))
	t.Run("denied", func(t *testing.T) { l.probe(t, "TestDenied") })
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	t.Run("deferred", func(t *testing.T) { l.probe(t, "TestDeferred") })
	t.Run("delayedRead", func(t *testing.T) { l.disconnect(t, "TestDelayedRead") })
	t.Run("commitLoss", func(t *testing.T) {
		l.disconnect(t, "TestCommitLoss")
	})
	t.Run("reconcile", func(t *testing.T) {
		restarted := l.another(t, "8085", false)
		l.probe(t, "TestReconcile")
		stop(t, restarted)
	})
	t.Run("inFlight", func(t *testing.T) { l.disconnect(t, "TestInFlight") })
	stop(t, second)
	t.Run("upgrade", l.upgrade)
	stop(t, api)
	check(t, probe.StopPostgres(l.pg))
}
