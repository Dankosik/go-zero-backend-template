//go:build data

package integration_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"os"
	"strings"
	"testing"
)

const valkeyImage = "valkey/valkey:9.2.2-alpine@sha256:ae04a5023e8dcdcf6aee74542ca38e1e55769bad888e7b2fb99c232b6a63b21a"

func (l *lab) startCache(t *testing.T) string {
	t.Helper()
	display, admin := []byte(rand.Text()), []byte(rand.Text())
	write(t, l.scratch+"/notes_app/cache", display)
	write(t, l.scratch+"/probe/notes_display", display)
	write(t, l.scratch+"/probe/valkey_admin", admin)
	acl := fmt.Sprintf("user default off\nuser notes_display on #%x ~local:notes:display:* -@all +get +set +del\nuser operator on #%x ~* &* +@all\n",
		sha256.Sum256(display), sha256.Sum256(admin))
	write(t, l.scratch+"/valkey/users.acl", []byte(acl))
	return l.start(t, "999:1000", "valkey-server", []string{"--mount", bind(l.scratch+"/valkey", "/server"),
		"--mount", bind(l.product+"/deploy/valkey.conf", "/valkey.conf"), "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--memory", "128m"}, valkeyImage, "/valkey.conf")
}

func TestCache(t *testing.T) {
	l := newLab(t)
	c := composition{Postgres: true, Cache: true}
	l.secrets(t, c)
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	check(t, os.Chmod(l.scratch+"/notes_app/access", 0666))
	l.generate(t, c)
	l.buildImage(t)
	l.startPostgres(t)
	l.migrate(t, "applied=2")
	l.psql(t, "notes", `GRANT CONNECT ON DATABASE notes TO notes_app;
 CREATE EXTENSION pg_stat_statements;
 INSERT INTO app.note(space_id,id,title) SELECT 1,id,'item-'||id FROM generate_series(1,120) id;`)
	cache := l.startCache(t)
	if !t.Run("client", func(t *testing.T) { l.probe(t, "TestValkey") }) {
		return
	}
	a, b := l.serve(t), l.another(t, "8083", false)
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
	logs := stop(t, a) + "\n" + stop(t, b)
	t.Run("solo", func(t *testing.T) {
		stop(t, cache)
		stop(t, l.pg)
		for _, id := range []string{l.pg, cache} {
			if docker(t, "inspect", "--format", "{{.State.Running}}", id) != "false" {
				t.Fatal("neighbor still running")
			}
		}
		l.solo(t)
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
