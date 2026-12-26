//go:build integration

package probe_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	replica = "http://127.0.0.1:8083"
	rename  = "/v1/notes/rename"
)

func change(id, expected, key int, title string) string {
	encoded, err := json.Marshal(title)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf(`{"id":%d,"expected":%d,"op":"%08x-4c17-41d9-bc14-c391a1c99901","title":%s}`, id, expected, key, encoded)
}

func raceEdits(t *testing.T, id int, a, b string) [2]reply {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	execSQL(t, blocker, "BEGIN")
	var wg sync.WaitGroup
	defer func() {
		cancel()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	assertSQL(t, blocker, "SELECT revision=1 FROM app.note WHERE space_id=1 AND id=$1 FOR NO KEY UPDATE", id)
	first, second := make(chan reply, 1), make(chan reply, 1)
	wg.Go(func() { first <- request(ctx, api, rename, a) })
	wg.Go(func() { second <- request(ctx, replica, rename, b) })
	held(t, observer, "notes_app", 2)
	execSQL(t, blocker, "ROLLBACK")
	return [2]reply{<-first, <-second}
}

func TestEdits(t *testing.T) {
	ctx := t.Context()
	awaitReady(t, api)
	awaitReady(t, replica)
	observer := session(t, "postgres")
	execSQL(t, observer, "INSERT INTO app.note(space_id,id,title) VALUES(1,10,'ten'),(1,11,'eleven'),(1,12,'twelve'),(1,13,'thirteen'),(2,10,'private'),(2,14,'foreign')")
	input := change(10, 1, 1, "accepted")
	for _, got := range raceEdits(t, 10, input, input) {
		got.expect(t, 200, `{"revision":2}`)
	}
	assertSQL(t, observer, `SELECT title='accepted' AND revision=2 AND (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND actor=7 AND note_id=10 AND expected=1 AND title='accepted')
    FROM app.note WHERE space_id=1 AND id=10`)
	assertSQL(t, observer, "SELECT revision=1 AND title='private' FROM app.note WHERE space_id=2 AND id=10")
	for _, mismatch := range []string{change(10, 1, 1, "different"), change(10, 2, 1, "accepted"), change(11, 1, 1, "accepted")} {
		request(ctx, api, rename, mismatch).expect(t, 422, "idempotency_payload_mismatch")
	}
	request(ctx, replica, rename, change(10, 2, 2, "later")).expect(t, 200, `{"revision":3}`)
	request(ctx, api, rename, input).expect(t, 200, `{"revision":2}`)
	assertSQL(t, observer, `SELECT title='later' AND revision=3 AND (SELECT count(*)=2 FROM app.edit WHERE note_id=10)
    FROM app.note WHERE space_id=1 AND id=10`)
	for _, trial := range []struct {
		id, keyA, keyB, status int
		before, code           string
	}{
		{11, 113, 114, 409, "eleven", "version_conflict"},
		{12, 123, 123, 422, "twelve", "idempotency_payload_mismatch"},
	} {
		endpoints := [2]string{api, replica}
		for _, addr := range endpoints {
			request(ctx, addr, "/v1/notes/get", item(trial.id)).expect(t, 200, fmt.Sprintf(`{"title":%q,"revision":1}`, trial.before))
		}
		titles := [2]string{"one", "two"}
		edits := [2]string{change(trial.id, 1, trial.keyA, titles[0]), change(trial.id, 1, trial.keyB, titles[1])}
		results := raceEdits(t, trial.id, edits[0], edits[1])
		winner, loser := 0, 1
		if results[1].status == 200 {
			winner, loser = 1, 0
		}
		results[winner].expect(t, 200, `{"revision":2}`)
		results[loser].expect(t, trial.status, trial.code)
		assertSQL(t, observer, `SELECT title=$2 AND revision=2 AND (SELECT count(*)=1 AND bool_and(title=$2) FROM app.edit WHERE note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, trial.id, titles[winner])
		if trial.code == "version_conflict" {
			request(ctx, endpoints[loser], "/v1/notes/get", item(trial.id)).expect(t, 200, fmt.Sprintf(`{"title":%q,"revision":2}`, titles[winner]))
			request(ctx, endpoints[loser], rename, change(trial.id, 2, 115, "reviewed")).expect(t, 200, `{"revision":3}`)
			request(ctx, endpoints[winner], rename, edits[winner]).expect(t, 200, `{"revision":2}`)
			assertSQL(t, observer, `SELECT title='reviewed' AND revision=3 AND (SELECT count(*)=2 FROM app.edit WHERE note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, trial.id)
		}
	}
	request(ctx, replica, rename, change(13, 2, 13, "wrong")).expect(t, 409, "version_conflict")
	assertSQL(t, observer, "SELECT NOT EXISTS(SELECT FROM app.edit WHERE note_id=13)")
	request(ctx, api, rename, change(13, 1, 13, "correct")).expect(t, 200, `{"revision":2}`)
	for _, id := range []int{14, 16} {
		request(ctx, api, "/v1/notes/get", item(id)).expect(t, 404, "not_found")
		request(ctx, api, rename, change(id, 1, id, "private")).expect(t, 409, "version_conflict")
	}
	assertSQL(t, observer, "SELECT revision=1 AND title='foreign' AND NOT EXISTS(SELECT FROM app.edit WHERE note_id IN (14,16)) FROM app.note WHERE space_id=2 AND id=14")
}

func TestInput(t *testing.T) {
	const id = 15
	valid := change(id, 1, 15, "exact")
	observer := session(t, "postgres")
	execSQL(t, observer, "INSERT INTO app.note(space_id,id,title) VALUES(1,15,'before')")
	for _, body := range []string{
		"{}", `{"space_id":1,` + valid[1:], valid + "{}",
		strings.Replace(valid, "0000000f", "wrong", 1),
		strings.Replace(valid, "0000000f-4c17-41d9-bc14-c391a1c99901", "00000000-0000-0000-0000-000000000000", 1),
		change(0, 1, 15, "invalid"), change(id, 0, 15, "invalid"), change(id, 1, 15, ""),
		change(id, 1, 15, strings.Repeat("ü", 257)),
		strings.Replace(valid, `"expected":1`, `"expected":9223372036854775807`, 1),
	} {
		request(t.Context(), api, rename, body).expect(t, 400, "invalid_request")
	}
	assertSQL(t, observer, "SELECT title='before' AND revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE note_id=15) FROM app.note WHERE space_id=1 AND id=15")
	request(t.Context(), api, rename, change(id, 1, 15, strings.Repeat("ü", 256))).expect(t, 200, `{"revision":2}`)
}

func TestDenied(t *testing.T) {
	// Revoke access after both callers enter SQL to recover a lost response.
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.edit IN SHARE MODE")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	done := make(chan reply, 2)
	for _, title := range []string{"persisted", "changed"} {
		wg.Go(func() { done <- request(ctx, api, rename, change(30, 1, 30, title)) })
	}
	held(t, observer, "notes_app", 2)
	if err := os.WriteFile("/grant", []byte("deny"), 0o600); err != nil {
		t.Fatal("cannot revoke fixture permission")
	}
	execSQL(t, blocker, "ROLLBACK")
	for range 2 {
		(<-done).expect(t, 403, "forbidden")
	}
	for _, route := range []string{"/v1/notes/get", rename} {
		request(t.Context(), api, route, "{").expect(t, 403, "forbidden")
	}
	request(t.Context(), api, rename, change(10, 1, 1, "accepted")).expect(t, 403, "forbidden")
	request(t.Context(), api, rename, change(10, 1, 1, "different")).expect(t, 403, "forbidden")
	request(t.Context(), api, "/v1/notes/get", `{"id":10}`).expect(t, 403, "forbidden")
}

func TestCancelEdit(t *testing.T) {
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	execSQL(t, observer, "INSERT INTO app.note(space_id,id,title) VALUES(1,50,'initial')")
	execSQL(t, blocker, "BEGIN")
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancel()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	assertSQL(t, blocker, "SELECT revision=1 FROM app.note WHERE space_id=1 AND id=50 FOR NO KEY UPDATE")
	body := change(50, 1, 50, probe.Marker)
	done := make(chan reply, 1)
	wg.Go(func() { done <- request(ctx, api, rename, body) })
	held(t, observer, "notes_app", 1)
	cancel()
	if r := <-done; r.status != 0 || !errors.Is(r.err, context.Canceled) {
		t.Fatal("canceled request unexpectedly completed")
	}
	pgtest.AwaitSQL(t, observer, time.Second, time.Millisecond,
		"SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app' AND xact_start IS NOT NULL)")
	execSQL(t, blocker, "ROLLBACK")
	assertSQL(t, observer, "SELECT title='initial' AND revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE note_id=50) FROM app.note WHERE space_id=1 AND id=50")
	request(t.Context(), api, rename, body).expect(t, 200, `{"revision":2}`)
}

func TestDeferred(t *testing.T) {
	admin := session(t, "postgres")
	execSQL(t, admin, `INSERT INTO app.note(space_id,id,title) VALUES(1,20,'before');
 CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
    RAISE EXCEPTION USING ERRCODE=NEW.title, MESSAGE='injected database error', SCHEMA='app', TABLE='note', CONSTRAINT='note_confirmed';
 END;
 $$;
 CREATE CONSTRAINT TRIGGER note_confirmed AFTER UPDATE ON app.note DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.id=20) EXECUTE FUNCTION app.reject_commit();`)
	defer execCleanupSQL(t, admin, `DROP TRIGGER IF EXISTS note_confirmed ON app.note; DROP FUNCTION IF EXISTS app.reject_commit();`)
	for _, tc := range []struct {
		state  string
		status int
		code   string
	}{
		{pgerrcode.CheckViolation, 500, "internal"},
		{pgerrcode.SerializationFailure, 503, "unavailable"},
		{pgerrcode.DeadlockDetected, 503, "unavailable"},
		{pgerrcode.StatementCompletionUnknown, 500, "outcome_unknown"},
		{pgerrcode.TransactionResolutionUnknown, 500, "outcome_unknown"},
	} {
		request(t.Context(), api, rename, change(20, 1, 20, tc.state)).expect(t, tc.status, tc.code)
		assertSQL(t, admin, `SELECT title='before' AND revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE note_id=20) FROM app.note WHERE space_id=1 AND id=20`)
	}
	execSQL(t, admin, `DROP TRIGGER note_confirmed ON app.note; DROP FUNCTION app.reject_commit();`)
	request(t.Context(), api, rename, change(20, 1, 20, "after")).expect(t, http.StatusOK, `{"revision":2}`)
}
