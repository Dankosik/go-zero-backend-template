//go:build data

package integration_test

import (
	"bytes"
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
	"gopkg.in/yaml.v2"
)

func newLab(t *testing.T) *lab {
	t.Helper()
	t.Setenv("GOWORK", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")
	root, err := filepath.Abs("../..")
	check(t, err)
	if !strings.HasPrefix(docker(t, "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"), "unix://") {
		t.Fatal("data verification requires a local Docker socket")
	}
	arch := docker(t, "version", "--format", "{{.Server.Arch}}")
	if arch != "amd64" && arch != "arm64" {
		t.Fatal("expected linux/amd64 or linux/arm64")
	}
	base := regexp.MustCompile("(?m)^FROM (gcr.io/distroless/static-[^@ ]+@sha256:[a-f0-9]{64})$").FindSubmatch(read(t, root+"/build/Dockerfile"))
	if base == nil {
		t.Fatal("missing pinned static runtime")
	}
	return &lab{root: root, product: t.TempDir() + "/library", scratch: t.TempDir(), arch: arch, runtime: string(base[1])}
}

func (l *lab) compile(t *testing.T, dir, output string, args ...string) {
	t.Helper()
	flags := []string{args[0], "-mod=readonly", "-buildvcs=false", "-trimpath", "-pgo=off", "-o", output}
	cmd := exec.CommandContext(t.Context(), "go", append(flags, args[1:]...)...)
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), "GOOS=linux", "GOARCH="+l.arch, "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("compile %s: %v\n%s", args, err, out)
	}
}

type composition struct {
	Postgres bool `json:"postgres"`
	Cache    bool `json:"cache"`
}

func (l *lab) generate(t *testing.T, c composition) {
	t.Helper()
	args := []string{"just", "new-project", "example.org/library", l.product}
	if c.Cache {
		args = append(args, "--cache")
	}
	if c.Postgres {
		args = append(args, "--postgres")
	}
	run(t, l.root, args...)
	l.checkExport(t, c)
	if c.Postgres {
		migrate := exec.CommandContext(t.Context(), "just", "migrate", "notes")
		migrate.Dir = l.product
		migrate.Env = append(migrate.Environ(), "DATA_ADDRESS=", "DATA_CA_FILE=", "DATA_PASSWORD_FILE=")
		if msg, err := migrate.CombinedOutput(); err == nil || !bytes.Contains(msg, []byte("postgres_config")) {
			t.Fatal("migration recipe must call the configuration-checked job")
		}
	}
	run(t, l.product, "just", "tools")
	for _, binary := range []string{"goctl", "protoc-gen-go", "protoc-gen-go-grpc"} {
		info, err := os.Lstat(filepath.Join(l.product, ".tools/bin", binary))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
			t.Fatalf("product did not install its own %s", binary)
		}
	}
	run(t, l.product, "just", "add-service", "solo", "api")
	if c != (composition{}) {
		run(t, l.product, "just", "add-service", "notes", "api")
		l.installNotes(t, c)
	}
	l.regenerate(t)
	run(t, l.product, "just", "static-inputs")
	l.checkCommands(t, c)
	l.rejectMismatches(t, c)
	if c.Postgres {
		l.compile(t, l.product, l.scratch+"/migrate", "build", "./dev/migrate")
		l.compile(t, l.product, l.scratch+"/rollback", "test", "-c", "-tags=data", "./services/notes/internal/repository")
	}
	if c != (composition{}) {
		l.compile(t, l.root, l.scratch+"/case", "test", "-c", "-tags=data", "./tests/integration/probe")
	}
}

func (l *lab) rejectMismatches(t *testing.T, c composition) {
	t.Helper()
	reject := func(diagnostic string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "just", "list-targets", "--json")
		cmd.Dir = l.product
		out, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte(diagnostic)) {
			t.Fatalf("inventory did not reject %s", diagnostic)
		}
	}
	meta := l.product + "/.foundation.json"
	original := read(t, meta)
	checks := []string{"module"}
	if c == (composition{Postgres: true}) {
		checks = []string{"module", "source_commit", "generator_version", "unknown", "postgres", "cache"}
	}
	for _, bad := range checks {
		var fields map[string]string
		check(t, json.Unmarshal(original, &fields))
		fields[bad] = "false"
		if bad == "module" {
			fields[bad] = "example.org/different"
		}
		data, err := json.Marshal(fields)
		check(t, err)
		write(t, meta, data)
		reject(".foundation.json")
	}
	write(t, meta, original)
	var assets []string
	if c.Cache {
		assets = append(assets, "internal/platform/redis/client.go", "deploy/valkey.conf")
	}
	if c.Postgres {
		assets = append(assets, "dev/migrate/main.go", "dev/postgres.just", "services/notes/migrations")
	}
	for _, file := range assets {
		path := l.product + "/" + file
		check(t, os.Rename(path, path+".removed"))
		reject(file)
		check(t, os.Rename(path+".removed", path))
	}
	if c == (composition{}) {
		return
	}
	api := l.product + "/services/notes/etc/notes.yaml"
	solo := l.product + "/services/solo/etc/solo.yaml"
	config, plain := read(t, api), read(t, solo)
	write(t, api, plain)
	reject("notes/notes imports")
	write(t, api, config)
	write(t, solo, config)
	if c.Postgres {
		reject("owner's database and app login")
		write(t, solo, bytes.ReplaceAll(config, []byte("notes"), []byte("solo")))
		reject("services/solo/migrations")
		sql := l.product + "/services/solo/migrations/00001_solo.sql"
		write(t, sql, []byte("-- +goose Up\nSELECT 1;\n"))
		reject("solo/solo imports")
		check(t, os.Remove(sql))
		check(t, os.Remove(filepath.Dir(sql)))
	} else {
		reject("solo/solo imports")
	}
	write(t, solo, plain)
	if !c.Postgres {
		write(t, solo, append(plain, []byte("Postgres: {}\n")...))
		reject("--postgres")
		write(t, solo, plain)
	}
	if !c.Cache {
		write(t, solo, append(plain, []byte("Cache: {}\n")...))
		reject("--cache")
		write(t, solo, plain)
	}
	run(t, l.product, "just", "list-targets", "--json")
}

func (l *lab) smokeProduct(t *testing.T, name string) (string, []byte) {
	t.Helper()
	id := name + "/" + name
	cmd := exec.CommandContext(t.Context(), "just", "smoke", name)
	cmd.Dir = l.product
	out, err := cmd.CombinedOutput()
	var image string
	if _, stat := os.Stat(l.product + "/out/local/images/" + id + "/image.json"); err == nil || stat == nil {
		image = l.built(t, name)
	}
	if bytes.Contains(out, []byte(probe.Marker)) {
		t.Fatal("sensitive marker in product smoke output")
	}
	if err != nil {
		location := regexp.MustCompile(`[a-z]+_test\.go:[0-9]+:`).FindAll(out, -1)
		if len(location) > 0 && bytes.Contains(out, []byte("--- FAIL: TestContainers")) {
			t.Fatalf("%s product image smoke failed at %s %v", id, location[len(location)-1], err)
		}
		t.Fatalf("%s product image build or smoke failed: %v", id, err)
	}
	for _, step := range []string{"healthy", "drain"} {
		if !bytes.Contains(out, []byte(id+" "+step+" passed")) {
			t.Fatalf("missing product smoke control %s %s", id, step)
		}
	}
	return image, out
}

func (l *lab) buildImage(t *testing.T) {
	t.Helper()
	var out []byte
	l.app, out = l.smokeProduct(t, "notes")
	var selected map[string]string
	check(t, json.Unmarshal(read(t, l.product+"/.foundation.json"), &selected))
	for feature, msg := range map[string]string{"postgres": "notes/notes isolated PostgreSQL applied=", "cache": "notes isolated Valkey ready"} {
		if bytes.Contains(out, []byte(msg)) != (selected[feature] == "true") {
			t.Fatalf("product smoke did not match %s selection", feature)
		}
	}
}

func (l *lab) built(t *testing.T, name string) string {
	t.Helper()
	var image struct {
		ID       string `json:"image_id"`
		Repo     string `json:"repository"`
		Platform string `json:"platform"`
	}
	id := name + "/" + name
	root, err := filepath.EvalSymlinks(l.product)
	check(t, err)
	checkout := sha256.Sum256([]byte(root + "\n"))
	repo := fmt.Sprintf("local-%x/%s", checkout[:8], id)
	record, err := os.ReadFile(l.product + "/out/local/images/" + id + "/image.json")
	if err != nil || json.Unmarshal(record, &image) != nil || image.Repo != repo || image.Platform != "linux/"+l.arch || !strings.HasPrefix(image.ID, "sha256:") || !idPattern.MatchString(image.ID[7:]) {
		t.Fatal("missing or invalid product image record")
	}
	tag := image.Repo + ":local"
	t.Cleanup(func() {
		got, err := exec.Command("docker", "image", "inspect", "--format", "{{.Id}}", tag).Output()
		if err != nil || strings.TrimSpace(string(got)) != image.ID || exec.Command("docker", "image", "rm", tag).Run() != nil {
			t.Error("could not retire owned image tag")
		}
	})
	var refs map[string]string
	if json.Unmarshal(read(t, l.product+"/out/local/refs.json"), &refs) != nil || refs[id] != image.ID {
		t.Fatalf("%s local image reference mismatch", id)
	}
	if docker(t, "image", "inspect", "--format", "{{.Id}} {{.Config.User}}", tag) != image.ID+" 65532:65532" {
		t.Fatal("expected non-root image at the built ID")
	}
	return image.ID
}

var migrationOutcome = regexp.MustCompile("^(postgres_config|postgres_target|migration_(usage|sources|timeout|failed|history|postconditions|bundle|session)|applied=[0-9]+)$")

func (l *lab) migrate(t *testing.T, expect string) {
	t.Helper()
	id := l.start(t, "65532:65532", "/migrate", []string{"--workdir", "/", "--mount", bind(l.scratch+"/migrate", "/migrate"),
		"--mount", bind(l.scratch+"/notes_migrator", "/run/migration"),
		"--mount", bind(l.product+"/services/notes/migrations", "/services/notes/migrations"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=127.0.0.1:5432"}, l.runtime, "notes")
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
	id := l.prepareService(t, l.product+"/services/notes/etc/notes.yaml")
	docker(t, "start", id)
	return id
}

func (l *lab) prepareService(t *testing.T, config string, options ...string) string {
	t.Helper()
	return l.create(t, "65532:65532", "/app", append(options, "--mount", bind(l.scratch+"/notes_app", "/run/notes"),
		"--mount", bind(config, "/config/service.yaml")), l.app, "-f", "/config/service.yaml")
}

func (l *lab) another(t *testing.T, port string, fault bool) string {
	t.Helper()
	id := l.prepareReplica(t, port, fault)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareReplica(t *testing.T, port string, fault bool) string {
	t.Helper()
	var cfg map[string]any
	check(t, yaml.UnmarshalStrict(read(t, l.product+"/services/notes/etc/notes.yaml"), &cfg))
	cfg["ListenOn"] = "127.0.0.1:" + port
	if fault {
		db := cfg["Postgres"].(map[any]any)
		db["Address"] = "127.0.0.1:55432"
		db["MaxConns"] = 1
	}
	data, err := yaml.Marshal(cfg)
	check(t, err)
	path := l.scratch + "/" + port + ".yaml"
	write(t, path, data)
	return l.prepareService(t, path)
}

func stop(t *testing.T, id string) string {
	t.Helper()
	docker(t, "stop", "--time", "8", id)
	return expectExit(t, id, 0)
}

func (l *lab) probe(t *testing.T, name string) {
	t.Helper()
	result(t, l.startProbe(t, name), name)
}

func (l *lab) startProbe(t *testing.T, name string) string {
	t.Helper()
	id := l.prepareProbe(t, name)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareProbe(t *testing.T, name string) string {
	t.Helper()
	path := l.scratch + "/case"
	if name == "TestRollback" || name == "TestPreview" {
		path = l.scratch + "/rollback"
	}
	mounts := []string{"--mount", bind(path, "/case"), "--mount", bind(l.scratch+"/probe", "/run/probe")}
	if name == "TestRevoked" {
		mounts = append(mounts, "--mount", "type=bind,src="+l.scratch+"/notes_app/access,dst=/grant")
	}
	if name == "TestTerm" || name == "TestKill" {
		mounts = append(mounts, "--pid", "container:"+l.network)
	}
	return l.create(t, "65532:65532", "/case", mounts, l.runtime, "-test.v", "-test.timeout=45s", "-test.run=^"+name+"$")
}

func result(t *testing.T, id, name string) {
	t.Helper()
	out, logs, err := waitOutput(t.Context(), id)
	check(t, err)
	if out != "0" || bytes.Count(logs, []byte("=== RUN   "+name+"\n")) != 1 || bytes.Count(logs, []byte("--- PASS: "+name+" (")) != 1 ||
		bytes.Contains(logs, []byte("--- SKIP:")) || !bytes.HasSuffix(bytes.TrimSpace(logs), []byte("PASS")) {
		t.Fatalf("required isolated probe %s failed: %s", name, logs)
	}
	required := map[string][]string{
		"TestRollback": {"panic", "cancel", "stale", "update", "constraint", "serialization", "deadlock", "unknown_statement", "unknown_transaction", "aborted"},
		"TestStock":    {"last_unit_commit", "last_unit_rollback", "multiple_items"},
		"TestPreview":  {"late_set", "future", "expired", "identity", "untrusted", "late_get", "cancel_get", "permission", "final_age", "admission", "stale_source", "pools"},
	}
	for _, sub := range required[name] {
		if bytes.Count(logs, []byte("--- PASS: "+name+"/"+sub+" (")) != 1 {
			t.Fatalf("missing required isolated case %s/%s", name, sub)
		}
	}
	if name == "TestOffline" {
		reports := regexp.MustCompile(`display load many=(true|false) sent=\d+ ok=\d+ shed=\d+ sql=\d+ elapsed_ms=\d+ p95_ms=\d+ p99_ms=\d+`).FindAllString(string(logs), -1)
		if len(reports) != 2 {
			t.Fatal("missing display load results")
		}
		for _, report := range reports {
			t.Log(report)
		}
	}
}

func (l *lab) disconnect(t *testing.T, name string) {
	t.Helper()
	app := l.prepareReplica(t, "8084", true)
	probe := l.startProbe(t, name)
	end := time.Now().Add(10 * time.Second)
	for !strings.Contains(docker(t, "logs", probe), "database endpoint ready") {
		if time.Now().After(end) {
			t.Fatal("database probe unavailable")
		}
		time.Sleep(25 * time.Millisecond)
	}
	docker(t, "start", app)
	result(t, probe, name)
	stop(t, app)
}

func TestData(t *testing.T) {
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	l := newLab(t)
	c := composition{Postgres: true}
	l.secrets(t, c)
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	if !t.Run("export", func(t *testing.T) {
		l.generate(t, c)
	}) {
		return
	}
	run(t, l.product, "git", "init", "-q", "-b", "main")
	l.commit(t)
	l.buildImage(t)
	l.startPostgres(t)
	if !t.Run("bootstrap", func(t *testing.T) {
		l.psql(t, "notes", "GRANT CONNECT ON DATABASE notes TO notes_app;")
		expectExit(t, l.serve(t), 1)
		l.psql(t, "notes", "REVOKE CONNECT ON DATABASE notes FROM notes_app;")
		if l.psql(t, "notes", "SELECT to_regclass('app.note') IS NULL AND to_regclass('migrations.goose_db_version') IS NULL;") != "t" {
			t.Fatal("API performed DDL")
		}
		l.psql(t, "notes", "GRANT TEMP ON DATABASE notes TO notes_migrator;")
		l.migrate(t, "postgres_target")
		if l.psql(t, "notes", "SELECT to_regclass('app.note') IS NULL AND to_regclass('migrations.goose_db_version') IS NULL;") != "t" {
			t.Fatal("rejected migration session modified database")
		}
		l.psql(t, "notes", "REVOKE TEMP ON DATABASE notes FROM notes_migrator;")
		edit := l.product + "/services/notes/migrations/00002_edits.sql"
		check(t, os.Rename(edit, l.scratch+"/edits.sql"))
		l.migrate(t, "applied=1")
		l.migrate(t, "applied=0")
		check(t, os.Rename(l.scratch+"/edits.sql", edit))
		l.migrate(t, "applied=1")
		l.migrate(t, "applied=0")
		l.psql(t, "notes", "GRANT CONNECT ON DATABASE notes TO notes_app; INSERT INTO app.note(space_id,id,title) VALUES (1,1,'first'),(1,2,'second'),(2,1,'private');")
	}) {
		return
	}
	if !t.Run("roles", func(t *testing.T) { l.probe(t, "TestRoles") }) {
		return
	}
	t.Run("sessions", func(t *testing.T) { l.probe(t, "TestSessions") })
	t.Run("stock", func(t *testing.T) { l.probe(t, "TestStock") })
	t.Run("rollback", func(t *testing.T) { l.probe(t, "TestRollback") })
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
