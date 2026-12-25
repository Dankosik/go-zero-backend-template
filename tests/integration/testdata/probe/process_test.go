//go:build integration

package probe_test

import (
	"bufio"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestMarkers(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	get(ctx, api, "/missing/"+probe.Marker).expect(t, 404, "not_found")
	request(ctx, api, rename, `{"extra":"`+probe.Marker+`"}`).expect(t, 400, "invalid_request")
	admin := session(t, "postgres")
	execSQL(t, admin, `CREATE SEQUENCE app.signal_count;
GRANT USAGE ON SEQUENCE app.signal_count TO notes_app;
CREATE FUNCTION app.raise_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM nextval('app.signal_count');
 RAISE EXCEPTION 'discarded request fixture' USING DETAIL=NEW.title;
END; $$;
CREATE TRIGGER mark BEFORE INSERT ON app.edit FOR EACH ROW EXECUTE FUNCTION app.raise_signal();`)
	defer execCleanupSQL(t, admin, "DROP TRIGGER IF EXISTS mark ON app.edit; DROP FUNCTION IF EXISTS app.raise_signal(); DROP SEQUENCE IF EXISTS app.signal_count")
	control := session(t, "notes_app")
	_, err := control.Exec(ctx, `INSERT INTO app.edit(space_id,actor,op,note_id,expected,title)
 VALUES(1,7,'000000ff-4c17-41d9-bc14-c391a1c99901',207,1,$1)`, probe.Marker)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.RaiseException || pg.Detail != probe.Marker || pg.Message != "discarded request fixture" {
		t.Fatal("the driver did not receive the marked server error")
	}
	request(ctx, api, rename, change(207, 1, 207, probe.Marker)).expect(t, 500, "internal")
	assertSQL(t, admin, `SELECT is_called AND last_value=2 AND NOT EXISTS(SELECT FROM app.edit WHERE note_id=207) AND
 (SELECT revision=1 FROM app.note WHERE space_id=1 AND id=207) FROM app.signal_count`)
	execSQL(t, admin, "DROP TRIGGER mark ON app.edit; DROP FUNCTION app.raise_signal(); DROP SEQUENCE app.signal_count")
	for range 32 {
		conn, err := net.DialTimeout("tcp4", "127.0.0.1:8080", time.Second)
		if err != nil {
			t.Fatal("overload connection failed")
		}
		t.Cleanup(func() { _ = conn.Close() })
		if conn.SetDeadline(time.Now().Add(time.Second)) != nil {
			t.Fatal("cannot bound pressure control")
		}
		if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nContent-Type: application/json\r\nAuthorization: Bearer %s\r\nExpect: 100-continue\r\nContent-Length: 128\r\n\r\n", rename, probe.Marker); err != nil {
			t.Fatal("cannot hold body decoding")
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil || resp.StatusCode != http.StatusContinue || strings.Contains(fmt.Sprint(resp.Header), probe.Marker) {
			t.Fatal("overload control did not reach decoding")
		}
		resp.Body.Close()
	}
	request(ctx, api, rename, change(207, 1, 207, probe.Marker)).expect(t, 503, "unavailable")
	get(ctx, api, "/readyz").expect(t, 503, "unavailable")
	get(ctx, api, "/livez").expect(t, 200, "")
}

func TestEngineOffline(t *testing.T) {
	for _, endpoint := range []string{api, replica} {
		get(t.Context(), endpoint, "/livez").expect(t, 200, "")
		get(t.Context(), endpoint, "/readyz").expect(t, 503, "unavailable")
		request(t.Context(), endpoint, "/v1/notes/get", item(5)).expect(t, 503, "unavailable")
		get(t.Context(), endpoint, "/livez").expect(t, 200, "")
	}
}

func TestEngineRestored(t *testing.T) {
	for _, endpoint := range []string{api, replica} {
		awaitReady(t, endpoint)
		request(t.Context(), endpoint, "/v1/notes/get", item(5)).expect(t, 200, representation(5))
	}
	request(t.Context(), api, rename, change(201, 1, 201, "reconnected")).expect(t, 200, `{"revision":2}`)
	request(t.Context(), replica, "/v1/notes/get", item(201)).expect(t, 200, `{"title":"reconnected","revision":2}`)
}

func TestCurrentCredentials(t *testing.T) {
	awaitReady(t, api)
	request(t.Context(), api, "/v1/notes/get", item(208)).expect(t, 200, representation(208))
}

func TestStaleRoots(t *testing.T) {
	ctx := t.Context()
	operator(t)
	get(ctx, api, "/livez").expect(t, 200, "")
	get(ctx, api, "/readyz").expect(t, 503, "unavailable")
	request(ctx, api, display, item(210)).expect(t, 503, "unavailable")
	get(ctx, api, "/livez").expect(t, 200, "")
}

func TestStaleACL(t *testing.T) {
	ctx := t.Context()
	op := operator(t)
	awaitReady(t, api)
	checkACL(t, op)
	request(ctx, api, display, item(209)).expect(t, 200, representation(209))
	get(ctx, api, "/readyz").expect(t, 200, "")
	if count, err := op.Exists(ctx, key(209)).Result(); err != nil || count != 0 {
		t.Fatal("old cache login filled an application key")
	}
	denied, err := op.Do(ctx, "ACL", "LOG", 10).Slice()
	if err != nil || len(denied) == 0 {
		t.Fatal("cache fallback lacked a rejected login")
	}
	if op.Do(ctx, "ACL", "LOG", "RESET").Err() != nil {
		t.Fatal("cannot clear expected cache login failure")
	}
}

func TestNewLogins(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, role := range []string{"notes_app", "notes_migrator"} {
		session(t, role)
		login := func(cfg postgres.Config) error {
			if role == "notes_app" {
				return connect(ctx, cfg)
			}
			job, err := postgres.NewMigrationPool(ctx, "notes", cfg)
			if err != nil {
				return err
			}
			defer job.Close()
			return job.Ping(ctx)
		}
		cfg := database(role)
		if err := login(cfg); err != nil {
			t.Fatalf("new database login failed: %s", sqlState(err))
		}
		wrong := cfg
		wrong.PasswordFile = "/run/probe/old_" + role
		if code := sqlState(login(wrong)); code != pgerrcode.InvalidPassword {
			t.Fatalf("old database credential: expected %s, got %s", pgerrcode.InvalidPassword, code)
		}
		wrong = cfg
		wrong.CAFile = "/run/probe/old_ca.crt"
		if _, ok := errors.AsType[x509.UnknownAuthorityError](login(wrong)); !ok {
			t.Fatal("old database CA accepted or unexpected error")
		}
	}
	op := operator(t)
	cfg := cacheConfig()
	if err := openCache(t, cfg).Get(ctx, key(202)).Err(); !errors.Is(err, redis.Nil) {
		t.Fatal("fresh cache credentials did not permit a cold GET")
	}
	wrong := cfg
	wrong.PasswordFile = "/run/probe/old_notes_display"
	if err := openCache(t, wrong).Get(ctx, key(202)).Err(); err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatal("old cache credential did not receive WRONGPASS")
	}
	wrong = cfg
	wrong.CAFile = "/run/probe/old_ca.crt"
	if _, ok := errors.AsType[x509.UnknownAuthorityError](openCache(t, wrong).Get(ctx, key(202)).Err()); !ok {
		t.Fatal("old cache CA accepted or unexpected error")
	}
	if op.Do(ctx, "ACL", "LOG", "RESET").Err() != nil {
		t.Fatal("cannot reset expected ACL failures")
	}
	awaitReady(t, api)
	request(ctx, api, display, item(202)).expect(t, 200, representation(202))
	if ttl, err := op.PTTL(ctx, key(202)).Result(); err != nil || ttl <= 0 {
		t.Fatal("replacement process failed to refill cache")
	}
	checkACL(t, op)
}

func appPID(t *testing.T) int {
	t.Helper()
	return appPIDForConfig(t, "/config/service.yaml")
}

func appPIDForConfig(t *testing.T, configPath string) int {
	t.Helper()
	want := "/app\x00-f\x00" + configPath + "\x00"
	matches, err := filepath.Glob("/proc/[0-9]*/cmdline")
	if err != nil {
		t.Fatal("cannot inspect test PID namespace")
	}
	pid := 0
	for _, path := range matches {
		cmd, err := os.ReadFile(path)
		if err != nil || string(cmd) != want {
			continue
		}
		found, err := strconv.Atoi(filepath.Base(filepath.Dir(path)))
		if err != nil || found <= 1 || pid != 0 {
			t.Fatal("unexpected application processes for config")
		}
		pid = found
	}
	if pid == 0 {
		t.Fatalf("missing application for %s", configPath)
	}
	return pid
}

func signalAndCheckDrain(t *testing.T, pid int) {
	t.Helper()
	if syscall.Kill(pid, syscall.SIGTERM) != nil {
		t.Fatal("could not send TERM to application")
	}
	pollCtx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	pending := errors.New("drain not yet active")
	drained, err := backoff.Retry(pollCtx, func() (reply, error) {
		r := request(pollCtx, api, rename, `{}`)
		if r.err != nil {
			return reply{}, backoff.Permanent(fmt.Errorf("expected HTTP 503 or 400 while draining, got %d (%T)", r.status, r.err))
		}
		if r.status == http.StatusServiceUnavailable {
			return r, nil
		}
		if r.status != http.StatusBadRequest {
			return reply{}, backoff.Permanent(fmt.Errorf("expected HTTP 503 or 400 while draining, got %d", r.status))
		}
		r.expect(t, http.StatusBadRequest, "invalid_request")
		return reply{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal(err)
	}
	drained.expect(t, http.StatusServiceUnavailable, "unavailable")
	get(t.Context(), api, "/readyz").expect(t, 503, "unavailable")
	get(t.Context(), api, "/livez").expect(t, 200, "")
}

func writes(t *testing.T, op *redis.Client) [2]int {
	t.Helper()
	stats, err := op.Info(t.Context(), "commandstats").Result()
	if err != nil {
		t.Fatal("no command statistics")
	}
	var calls [2]int
	for i, name := range []string{"set", "del"} {
		prefix := "cmdstat_" + name + ":calls="
		found := false
		for line := range strings.Lines(stats) {
			rest, ok := strings.CutPrefix(strings.TrimSpace(line), prefix)
			if !ok {
				continue
			}
			countText, _, ok := strings.Cut(rest, ",")
			if !ok {
				continue
			}
			calls[i], err = strconv.Atoi(countText)
			if err != nil || calls[i] <= 0 {
				t.Fatal("invalid command counter")
			}
			found = true
			break
		}
		if !found {
			t.Fatalf("no %s control in command statistics", name)
		}
	}
	return calls
}

func TestTerm(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	pid := appPID(t)
	op := operator(t)
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	request(ctx, api, display, item(206)).expect(t, 200, representation(206))
	if ttl, err := op.PTTL(ctx, key(206)).Result(); err != nil || ttl <= 0 {
		t.Fatal("normal SET missed its positive control before TERM")
	}
	request(ctx, api, rename, change(206, 1, 206, "control")).expect(t, 200, `{"revision":2}`)
	if n, err := op.Exists(ctx, key(206), key(203)).Result(); err != nil || n != 0 {
		t.Fatal("expected cold keys after normal invalidation")
	}
	before := writes(t, op)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	reqCtx, cancelReq := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	edit, show := make(chan reply, 1), make(chan reply, 1)
	wg.Go(func() { edit <- request(reqCtx, api, rename, change(204, 1, 204, "drained")) })
	held(t, observer, "notes_app", 1)
	wg.Go(func() { show <- request(reqCtx, api, display, item(203)) })
	held(t, observer, "notes_app", 2)
	signalAndCheckDrain(t, pid)
	assertSQL(t, observer, `SELECT count(*)=2 AND bool_or(query LIKE 'UPDATE app.note%') AND bool_or(query LIKE 'SELECT title,%')
 FROM pg_stat_activity WHERE usename='notes_app' AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`)
	execSQL(t, blocker, "ROLLBACK")
	(<-show).expect(t, 200, representation(203))
	(<-edit).expect(t, 200, `{"revision":2}`)
	assertSQL(t, observer, `SELECT title='drained' AND revision=2 AND (SELECT count(*)=1 FROM app.edit WHERE note_id=204 AND title='drained')
 FROM app.note WHERE space_id=1 AND id=204`)
	if after := writes(t, op); after != before {
		t.Fatal("optional SET or DEL ran after the drain barrier")
	}
}

func TestKill(t *testing.T) {
	awaitReady(t, api)
	pid := appPID(t)
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	execSQL(t, blocker, "BEGIN")
	reqCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	assertSQL(t, blocker, "SELECT revision=1 FROM app.note WHERE space_id=1 AND id=205 FOR NO KEY UPDATE")
	edit := make(chan reply, 1)
	wg.Go(func() { edit <- request(reqCtx, api, rename, change(205, 1, 205, "retry")) })
	held(t, observer, "notes_app", 1)
	signalAndCheckDrain(t, pid)
	assertSQL(t, observer, `SELECT count(*)=1 FROM pg_stat_activity WHERE usename='notes_app' AND wait_event_type='Lock' AND query LIKE 'UPDATE app.note%' AND cardinality(pg_blocking_pids(pid))>0`)
	if syscall.Kill(pid, syscall.SIGKILL) != nil {
		t.Fatal("failed to force stop blocked process")
	}
	if r := <-edit; r.err == nil || r.status != 0 {
		t.Fatal("killed process incorrectly acknowledged write")
	}
	execSQL(t, blocker, "ROLLBACK")
	pgtest.AwaitSQL(t, observer, 3*time.Second, 5*time.Millisecond,
		"SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app')")
	assertSQL(t, observer, `SELECT revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE note_id=205)
 FROM app.note WHERE space_id=1 AND id=205`)
}

func TestAfterKill(t *testing.T) {
	awaitReady(t, api)
	ctx := t.Context()
	observer := session(t, "postgres")
	for _, test := range []struct {
		id    int
		title string
	}{{204, "drained"}, {205, "retry"}} {
		for range 2 {
			request(ctx, api, rename, change(test.id, 1, test.id, test.title)).expect(t, 200, `{"revision":2}`)
		}
		assertSQL(t, observer, `SELECT title=$2 AND revision=2 AND (SELECT count(*)=1 AND bool_and(title=$2) FROM app.edit WHERE note_id=$1)
   FROM app.note WHERE space_id=1 AND id=$1`, test.id, test.title)
		request(ctx, api, "/v1/notes/get", item(test.id)).expect(t, 200, fmt.Sprintf(`{"title":%q,"revision":2}`, test.title))
	}
}
