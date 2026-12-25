//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/probe"
)

func instance(t *testing.T, id string) string {
	t.Helper()
	state := docker(t, "inspect", "--format", "{{.State.Running}} {{.State.Pid}} {{.State.StartedAt}} {{.RestartCount}}", id)
	if !strings.HasPrefix(state, "true ") || !strings.HasSuffix(state, " 0") {
		t.Fatal("expected a running application without restarts")
	}
	return state
}

func (l *lab) exerciseRestart(t *testing.T) {
	t.Helper()
	check(t, probe.StopPostgres(l.pg))
	l.probe(t, "TestEngineOffline")
	docker(t, "start", l.pg)
	probe.WaitPostgres(t, l.pg)
	l.probe(t, "TestEngineRestored")
}

func (l *lab) rotate(t *testing.T, cache string) {
	t.Helper()
	old := l.serve(t)
	l.probe(t, "TestCurrentCredentials")
	started := instance(t, old)
	const query = "SELECT pid FROM pg_stat_activity WHERE usename='notes_app' ORDER BY pid"
	backend := l.psql(t, "notes", query)
	if backend == "" {
		t.Fatal("missing authenticated session before rotation")
	}
	for _, file := range []string{"notes_app", "notes_migrator", "notes_display", "ca.crt"} {
		write(t, l.scratch+"/probe/old_"+file, read(t, l.scratch+"/probe/"+file))
	}
	for _, role := range []string{"notes_app", "notes_migrator"} {
		password := probe.Password()
		l.psql(t, "postgres", fmt.Sprintf("ALTER ROLE %s PASSWORD '%s';", role, password))
		write(t, l.scratch+"/probe/"+role, password)
		write(t, l.scratch+"/"+role+"/password", password)
	}
	l.probe(t, "TestCurrentCredentials")
	if l.psql(t, "notes", query) != backend {
		t.Fatal("expected the original authenticated database session")
	}
	stop(t, cache)
	check(t, probe.StopPostgres(l.pg))
	crt := probe.IssueTLS(t, l.scratch, "postgres", "valkey")
	for _, dir := range []string{"probe", "notes_app", "notes_migrator"} {
		write(t, l.scratch+"/"+dir+"/ca.crt", crt)
	}
	l.cachePasswords(t)
	docker(t, "start", l.pg, cache)
	probe.WaitPostgres(t, l.pg)
	l.migrate(t, "notes", "applied=0")
	l.probe(t, "TestStaleRoots")
	if instance(t, old) != started {
		t.Fatal("pre-rotation process was replaced before checking its trust")
	}
	stale := stop(t, old)
	file := l.scratch + "/notes_app/cache"
	write(t, file, read(t, l.scratch+"/probe/old_notes_display"))
	badCache := l.serve(t)
	l.probe(t, "TestStaleACL")
	denied := stop(t, badCache)
	write(t, file, read(t, l.scratch+"/probe/notes_display"))
	app := l.serve(t)
	l.probe(t, "TestNewLogins")
	stop(t, app)
	if !strings.Contains(stale, `"outcome":"cache_tls"`) {
		t.Fatal("missing cache trust outcome on the old process")
	}
	if !strings.Contains(denied, `"outcome":"cache_auth"`) {
		t.Fatal("missing cache authentication outcome on the replacement")
	}
}

func verifyOrder(t *testing.T, logs string, forced bool) {
	t.Helper()
	var phases []string
	var set, del bool
	for line := range strings.Lines(logs) {
		var event struct {
			Content string `json:"content"`
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal([]byte(line), &event) != nil {
			continue
		}
		if event.Content == "notes shutdown" {
			phases = append(phases, event.Phase)
			continue
		}
		if len(phases) > 0 && (event.Content == "http request" || event.Content == "notes display" || event.Content == "notes postgres") {
			t.Fatal("a client was still in use during shutdown")
		}
		if event.Outcome == "cache_set_skipped" {
			set = true
		}
		if event.Outcome == "cache_del_skipped" {
			del = true
		}
	}
	if forced {
		if len(phases) > 0 {
			t.Fatal("forced stop reported clean shutdown")
		}
		return
	}
	if !set || !del {
		t.Fatal("expected both optional operations to be skipped")
	}
	if !slices.Equal(phases, []string{"users_done", "cache_closed", "postgres_closed", "logger_closing"}) {
		t.Fatal("missing or out-of-order shutdown phases")
	}
}

func (l *lab) blocked(t *testing.T, name string, exit int) {
	t.Helper()
	app := l.prepareService(t, l.configPath, "--pid", "container:"+l.network)
	docker(t, "start", app)
	l.probe(t, name, withPID())
	logs := expectExit(t, app, exit)
	if docker(t, "inspect", "--format", "{{.State.OOMKilled}} {{.State.Status}}", app) != "false exited" {
		t.Fatal("unexpected application exit or OOM")
	}
	verifyOrder(t, logs, exit != 0)
	l.assertDB(t, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app')")
}
