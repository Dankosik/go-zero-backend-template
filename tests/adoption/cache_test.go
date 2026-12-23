//go:build integration

package adoption_test

import (
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const valkeyImage = probe.ValkeyImage

func (l *lab) cachePasswords(t *testing.T) {
	t.Helper()
	display, admin := probe.Password(), probe.Password()
	write(t, l.scratch+"/notes_app/cache", display)
	write(t, l.scratch+"/probe/notes_display", display)
	write(t, l.scratch+"/probe/valkey_admin", admin)
	acl := probe.DisplayACL(map[string][]byte{"notes": display}) + fmt.Sprintf("user operator on #%x ~* &* +@all\n", sha256.Sum256(admin))
	write(t, l.scratch+"/valkey/users.acl", []byte(acl))
}

func (l *lab) startCache(t *testing.T) string {
	t.Helper()
	l.cachePasswords(t)
	return l.start(t, "999:1000", "valkey-server", []string{
		"--mount", bind(l.scratch+"/valkey", "/server"),
		"--mount", bind(l.checkout+"/deploy/valkey.conf", "/valkey.conf"), "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--memory", "128m",
	}, valkeyImage, "/valkey.conf")
}

func TestCache(t *testing.T) {
	l := newLab(t)
	l.prepare(t)
	t.Run("cacheOnly", func(t *testing.T) {
		only := *l
		only.configure(t, composition{Cache: true})
		only.network = only.start(t, "65532:65532", "sleep", nil, valkeyImage, "3600")
		cache := only.startCache(t)
		app := only.serve(t)
		only.probe(t, "TestCacheOnly")
		var hits int
		for line := range strings.Lines(stop(t, app)) {
			var event struct {
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Outcome == "cache_hit" {
				hits++
			}
		}
		if hits != 1 {
			t.Fatalf("expected a single warm cache-only response, got %d", hits)
		}
		stop(t, cache)
	})
	l.configure(t, composition{Postgres: true, Cache: true})
	check(t, os.Chmod(l.scratch+"/notes_app/access", 0o666))
	l.startPostgres(t, "notes")
	l.migrate(t, "notes", "applied=2")
	l.psql(t, "notes", `GRANT CONNECT ON DATABASE notes TO notes_app;
 CREATE EXTENSION pg_stat_statements;
 INSERT INTO app.note(space_id,id,title) SELECT 1,id,'item-'||id FROM generate_series(1,120) id;`)
	t.Run("noCache", func(t *testing.T) {
		var cfg map[string]any
		check(t, yaml.UnmarshalStrict(read(t, l.config), &cfg))
		delete(cfg, "Cache")
		delete(cfg, "TrustedClock")
		data, err := yaml.Marshal(cfg)
		check(t, err)
		noCacheConfig := l.scratch + "/nocache.yaml"
		write(t, noCacheConfig, data)
		app := l.prepareService(t, noCacheConfig)
		docker(t, "start", app)
		l.probe(t, "TestNoCache")
		out := stop(t, app)
		if !strings.Contains(out, `"outcome":"cache_bypass"`) {
			t.Fatal("missing cache_bypass outcome in cache-less mode")
		}
	})
	cache := l.startCache(t)
	if !t.Run("client", func(t *testing.T) { l.probe(t, "TestValkey") }) {
		return
	}
	if !t.Run("dns", func(t *testing.T) {
		write(t, l.scratch+"/hosts", []byte("127.0.0.1 valkey.test other.test\n"))
		id := l.start(t, "65532:65532", "/case", []string{
			"--mount", bind(l.scratch+"/case", "/case"),
			"--mount", bind(l.scratch+"/probe", "/run/probe"),
			"--mount", bind(l.scratch+"/hosts", "/etc/hosts"),
		}, l.runtime, "-test.v", "-test.timeout=15s", "-test.run=^TestValkeyDNS$")
		result(t, id, "TestValkeyDNS")
	}) {
		return
	}
	t.Run("close", func(t *testing.T) {
		bin := l.scratch + "/repository"
		id := l.start(t, "65532:65532", "/case", []string{
			"--mount", bind(bin, "/case"), "--mount", bind(l.scratch+"/notes_app", "/run/notes"),
			"--mount", bind(l.config, "/config/service.yaml"),
		}, l.runtime, "-test.v", "-test.timeout=15s", "-test.run=^TestCloseClients$")
		result(t, id, "TestCloseClients")
	})
	a, b := l.serve(t), l.another(t, "8083", false)
	beforeA, beforeB := instance(t, a), instance(t, b)
	t.Run("display", func(t *testing.T) { l.probe(t, "TestDisplay") })
	t.Run("revoked", func(t *testing.T) { l.probe(t, "TestRevoked") })
	write(t, l.scratch+"/notes_app/access", []byte("closed"))
	t.Run("access", func(t *testing.T) { l.probe(t, "TestCacheDenied") })
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	t.Run("pause", func(t *testing.T) { l.probe(t, "TestPause") })
	t.Run("deniedWrites", func(t *testing.T) { l.probe(t, "TestCacheWriteFailure") })
	t.Run("preview", func(t *testing.T) { l.probe(t, "TestPreview") })
	stop(t, cache)
	t.Run("outage", func(t *testing.T) { l.probe(t, "TestOffline") })
	docker(t, "start", cache)
	t.Run("recovery", func(t *testing.T) { l.probe(t, "TestCacheRecovery") })
	l.psql(t, "notes", "INSERT INTO app.note(space_id,id,title) SELECT 1,id,'item-'||id FROM generate_series(201,210) id;")
	if !t.Run("restart", func(t *testing.T) {
		l.exerciseRestart(t)
		if instance(t, a) != beforeA || instance(t, b) != beforeB {
			t.Fatal("application restarted with a store")
		}
	}) {
		return
	}
	logs := stop(t, a) + "\n" + stop(t, b)
	if !t.Run("rotation", func(t *testing.T) { l.rotate(t, cache) }) {
		return
	}
	t.Run("markers", func(t *testing.T) {
		app := l.serve(t)
		l.probe(t, "TestMarkers")
		output := stop(t, app)
		if strings.Contains(output, "discarded request fixture") || strings.Contains(output, "P0001") {
			t.Fatal("driver error text leaked into application output")
		}
		server, err := exec.CommandContext(t.Context(), "docker", "logs", l.pg).CombinedOutput()
		if err != nil || !strings.Contains(string(server), "discarded request fixture") || strings.Contains(string(server), probe.Marker) {
			t.Fatal("expected only the fixed diagnostic in PostgreSQL output")
		}
		for line := range strings.Lines(output) {
			var event struct {
				Phase   string `json:"phase"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Phase == "write" && event.Outcome == "failed" {
				return
			}
		}
		t.Fatal("expected a classified SQL failure in process output")
	})
	t.Run("term", func(t *testing.T) { l.blocked(t, "TestTerm", 0) })
	t.Run("kill", func(t *testing.T) { l.blocked(t, "TestKill", 137) })
	t.Run("afterKill", func(t *testing.T) {
		replacement := l.serve(t)
		l.probe(t, "TestAfterKill")
		stop(t, replacement)
	})
	t.Run("standalone", func(t *testing.T) {
		stop(t, cache)
		check(t, probe.StopPostgres(l.pg))
		for _, id := range []string{l.pg, cache} {
			if docker(t, "inspect", "--format", "{{.State.Running}}", id) != "false" {
				t.Fatal("neighbor still running")
			}
		}
		l.standalone(t)
	})
	counts := map[string]int{}
	for line := range strings.Lines(logs) {
		var event struct {
			Outcome string `json:"outcome"`
			Phase   string `json:"phase"`
			Panic   bool   `json:"panic"`
		}
		if json.Unmarshal([]byte(line), &event) == nil {
			if event.Panic {
				t.Error("unexpected application panic during cache operation")
			}
			if (event.Phase == "commit" || event.Phase == "write") && (event.Outcome == "outcome_unknown" || event.Outcome == "aborted" || event.Outcome == "failed" || event.Outcome == "timeout") {
				t.Errorf("unexpected write outcome: %s %s", event.Phase, event.Outcome)
			}
			counts[event.Outcome]++
		}
	}
	for _, name := range []string{"cache_hit", "cache_empty", "cache_miss", "cache_invalid", "cache_stale", "cache_set", "cache_del", "cache_set_failed", "cache_del_failed", "cache_timeout", "cache_error", "source_start", "source_rejected", "display_capacity"} {
		if counts[name] == 0 {
			t.Errorf("missing observed display outcome %s", name)
		}
	}
}

func TestCacheAdoptionExcludesTestServer(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/valkey.conf"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"endpoint", "runtime", "secretfile", "tlsroots", "web", "postgres", "redis"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	for _, sub := range [][]string{{"cmd", "notes"}, {"internal", "notes"}} {
		dst := append([]string{dir, "services", "notes"}, sub...)
		src := append([]string{root, "examples", "notes"}, sub...)
		check(t, os.CopyFS(filepath.Join(dst...), os.DirFS(filepath.Join(src...))))
	}
	rewriteProduct(t, dir, "example.com/backend/examples/notes", "example.org/acme/services/notes")

	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")
	withTestsBin := filepath.Join(binDir, "notes-with-tests")
	run(t, dir, "go", "build", "-mod=readonly", "-o", withTestsBin, "./services/notes/cmd/notes")
	adoptiontest.Binary(t, withTestsBin).Reject(t, "github.com/alicebob/miniredis/")
	deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./services/notes/cmd/notes")))
	deps.Reject(t, "github.com/alicebob/miniredis/", "example.com/backend", "example.com/backend/")

	check(t, filepath.WalkDir(filepath.Join(dir, "internal", "platform", "redis"), func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), "_test.go") {
			return walkErr
		}
		return os.Remove(path)
	}))
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/alicebob/miniredis/")
	run(t, dir, "go", "mod", "verify")
	noTestsBin := filepath.Join(binDir, "notes-without-tests")
	run(t, dir, "go", "build", "-mod=readonly", "-o", noTestsBin, "./services/notes/cmd/notes")
	adoptiontest.Binary(t, noTestsBin).Reject(t, "github.com/alicebob/miniredis/")
}
