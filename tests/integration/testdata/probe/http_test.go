//go:build integration

package probe_test

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/probe"
)

const api = "http://127.0.0.1:8080"

type reply struct {
	status int
	body   string
	header http.Header
	err    error
}

func get(ctx context.Context, address, path string) reply {
	r := probe.Get(ctx, address+path, 8192)
	return reply{r.Status, strings.TrimSpace(string(r.Body)), r.Header, r.Err}
}

func request(ctx context.Context, address, path, body string) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address+path, strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	probe.Mark(req)
	r := probe.Send(req, 8192)
	return reply{r.Status, strings.TrimSpace(string(r.Body)), r.Header, r.Err}
}

func (r reply) expect(t *testing.T, status int, body string) {
	t.Helper()
	if r.err != nil || r.status != status {
		t.Fatalf("expected HTTP %d, got %d (%T)", status, r.status, r.err)
	}
	if status >= 400 {
		title := http.StatusText(status)
		if body == "outcome_unknown" {
			title = "Retry only the original request with the same operation key"
		}
		if body == "dependency_unavailable" {
			title = "A dependency is unavailable"
		}
		if body == "idempotency_payload_mismatch" {
			title = "The operation key is bound to another request"
		}
		if body == "version_conflict" {
			title = "Check the latest version before retrying"
		}
		body = fmt.Sprintf(`{"status":%d,"code":%q,"title":%q}`, status, body, title)
	}
	if r.body != body {
		got, want := jsontext.Value(r.body), jsontext.Value(body)
		if got.Canonicalize() != nil || want.Canonicalize() != nil || string(got) != string(want) {
			t.Fatalf("unexpected HTTP %d representation", r.status)
		}
	}
}

func awaitReady(t *testing.T, address string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := probe.WaitReady(ctx, address, 200, 8192)
	if r.Err != nil || r.Status != 200 {
		t.Fatalf("API readiness failed, HTTP %d (%T)", r.Status, r.Err)
	}
}

func held(t *testing.T, admin *pgx.Conn, who string, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	peak := 0
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		var count int
		if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`, who).Scan(&count); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		peak = max(peak, count)
		if count >= n {
			return struct{}{}, nil
		}
		return struct{}{}, errors.New("lock waiters not yet observed")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("expected %d observed lock waiters, peak %d", n, peak)
	}
}

func TestReadiness(t *testing.T) {
	admin := session(t, "postgres")
	awaitReady(t, api)
	ctx := t.Context()
	const path = "/v1/notes/get"
	const body = `{"id":1}`
	const want = `{"title":"first","revision":1}`
	request(ctx, api, path, body).expect(t, 200, want)
	request(ctx, api, path, `{"id":2}`).expect(t, 200, `{"title":"second","revision":1}`)
	request(ctx, api, path, `{"id":3}`).expect(t, 404, "not_found")
	request(ctx, api, path, `{"id":1,"id":2}`).expect(t, 400, "invalid_request")
	request(ctx, api, path, `{"space_id":2,"id":1}`).expect(t, 400, "invalid_request")
	assertSQL(t, admin, `SELECT EXISTS (SELECT FROM pg_stat_activity a JOIN pg_stat_ssl s USING(pid) WHERE a.usename='notes_app' AND s.ssl)`)
	func() {
		execSQL(t, admin, "REVOKE SELECT (space_id) ON app.note FROM notes_app")
		defer execCleanupSQL(t, admin, "GRANT SELECT (space_id) ON app.note TO notes_app")
		get(ctx, api, "/readyz").expect(t, 503, "unavailable")
		get(ctx, api, "/livez").expect(t, 200, "")
		request(ctx, api, path, body).expect(t, 503, "unavailable")
	}()
	get(ctx, api, "/readyz").expect(t, 200, "")
	func() {
		execSQL(t, admin, "REVOKE INSERT ON app.edit FROM notes_app")
		defer execCleanupSQL(t, admin, "GRANT INSERT ON app.edit TO notes_app")
		get(ctx, api, "/readyz").expect(t, 503, "unavailable")
	}()
	get(ctx, api, "/readyz").expect(t, 200, "")
	func() {
		execSQL(t, admin, "ALTER TABLE app.edit RENAME COLUMN expected TO hidden")
		defer execCleanupSQL(t, admin, "ALTER TABLE app.edit RENAME COLUMN hidden TO expected")
		get(ctx, api, "/readyz").expect(t, 503, "unavailable")
	}()
	get(ctx, api, "/readyz").expect(t, 200, "")
	request(ctx, api, path, body).expect(t, 200, want)
	blocker := session(t, "postgres")
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	reqCtx, cancelReq := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		execCleanupSQL(t, blocker, "ROLLBACK")
		wg.Wait()
	}()
	done := make(chan reply, 1)
	start := time.Now()
	wg.Go(func() { done <- request(reqCtx, api, path, body) })
	held(t, admin, "notes_app", 1)
	(<-done).expect(t, 503, "unavailable")
	if time.Since(start) > time.Second {
		t.Fatal("SQL lock wait exceeded request budget")
	}
	execSQL(t, blocker, "ROLLBACK")
	request(ctx, api, path, body).expect(t, 200, want)
}
