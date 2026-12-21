//go:build messaging

package e2e_test

import (
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/testkit/mtls"
	"example.com/backend/internal/probe"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestProtectedNotes(t *testing.T) {
	const fixture = "../adoption/testdata/notes"
	l := &lab{bin: buildCommands(t, fixture+"/cmd/protected"), pg: pgtest.Start(t)}
	l.pg.Provision(t, fixture, "notes", "app")
	db := l.admin(t, "notes")
	execSQL(t, db, "INSERT INTO app.note(space_id,id,title) VALUES(1,1,'private')")
	const sessions = "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app')"
	noSessions := func() { await(t, "protected sessions to close", func() bool { return !verified(t, db, sessions) }) }
	dir := t.TempDir() + "/" + probe.Marker
	check(t, os.Mkdir(dir, 0700))
	check(t, mtls.Write(dir, "other"))
	token := rand.Text()
	writeKey := func(deadline time.Time) {
		check(t, os.WriteFile(dir+"/key", fmt.Appendf(nil, `{"token":%q,"expires":%d}`, token, deadline.Unix()), 0600))
	}
	valid := time.Now().Add(time.Hour)
	writeKey(valid)
	listener, err := net.Listen("tcp6", "[::1]:0")
	check(t, err)
	addr := listener.Addr().String()
	defer listener.Close()
	pg := l.pg.Config("notes_app")
	files := map[string]any{"CertFile": dir + "/server.pem", "KeyFile": dir + "/server.key"}
	settings := map[string]any{
		"ListenOn": addr, "TimeoutMillis": 5000, "ShutdownWaitMillis": 7050, "MaxBytes": 4096, "MaxConcurrent": 2,
		"Postgres": pg, "TLS": files, "TokenFile": dir + "/key",
	}
	start := func() *process { return l.start(t, "protected", nil, "-f", config(t, settings)) }
	checkLogs := func(p *process) string {
		t.Helper()
		out := p.output(t)
		for _, value := range []string{addr, pg.Address, pg.PasswordFile, dir, token, "private", "[::1]", "127.0.0.1"} {
			if strings.Contains(out, value) {
				t.Fatal("sensitive diagnostic")
			}
		}
		return out
	}
	refuse := func(reason string) {
		t.Helper()
		since := time.Now()
		p := start()
		if p.wait(t) == nil || p.cmd.ProcessState.ExitCode() != 1 || time.Since(since) > 4*time.Second {
			t.Fatal("expected bounded startup failure", reason)
		}
		out := checkLogs(p)
		if !strings.Contains(out, "phase="+reason) || strings.Contains(out, "users_done") {
			t.Fatalf("expected %s: %s", reason, out)
		}
		noSessions()
	}
	settings["Profile"] = "local"
	refuse("configuration_invalid")
	delete(settings, "Profile")
	files["KeyFile"] = dir + "/absent"
	refuse("trust_unavailable")
	files["KeyFile"] = dir + "/other.key"
	refuse("trust_unavailable")
	files["KeyFile"] = dir + "/server.key"
	writeKey(time.Now().Add(-time.Hour))
	refuse("trust_unavailable")
	check(t, os.WriteFile(dir+"/key", fmt.Appendf(nil, `{"token":"%s\u0000","expires":%d}`, token, valid.Unix()), 0600))
	refuse("trust_unavailable")
	writeKey(valid)
	refuse("listen_failed")
	check(t, listener.Close())
	bad := pg
	bad.Address = freeAddr(t)
	settings["Postgres"] = bad
	refuse("postgres_unavailable")
	bad = pg
	bad.User = "notes_migrator"
	settings["Postgres"] = bad
	refuse("configuration_invalid")
	bad = pg
	bad.CAFile = dir + "/ca.pem"
	settings["Postgres"] = bad
	refuse("postgres_trust_failed")
	bad = pg
	bad.PasswordFile = dir + "/wrong"
	check(t, os.WriteFile(bad.PasswordFile, probe.Password(), 0600))
	settings["Postgres"] = bad
	refuse("postgres_access_failed")
	settings["Postgres"] = pg
	execSQL(t, db, "GRANT CREATE ON SCHEMA app TO notes_app")
	refuse("postgres_access_failed")
	execSQL(t, db, "REVOKE CREATE ON SCHEMA app FROM notes_app")
	execSQL(t, db, "ALTER TABLE app.note RENAME COLUMN title TO incompatible")
	refuse("postgres_access_failed")
	execSQL(t, db, "ALTER TABLE app.note RENAME COLUMN incompatible TO title; REVOKE SELECT(id) ON app.note FROM notes_app")
	refuse("postgres_access_failed")
	execSQL(t, db, "GRANT SELECT(id) ON app.note TO notes_app")
	execSQL(t, db, "REVOKE CONNECT ON DATABASE notes FROM notes_app")
	refuse("postgres_access_failed")
	execSQL(t, db, "GRANT CONNECT ON DATABASE notes TO notes_app")
	execSQL(t, db, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	refuse("postgres_unavailable")
	execSQL(t, db, "ROLLBACK")
	execSQL(t, db, "ALTER TABLE app.note ALTER COLUMN title DROP NOT NULL; UPDATE app.note SET title=NULL WHERE space_id=1 AND id=1")
	refuse("postgres_access_failed")
	execSQL(t, db, "UPDATE app.note SET title='private' WHERE space_id=1 AND id=1; ALTER TABLE app.note ALTER COLUMN title SET NOT NULL")

	blocked := l.pg.Gate(t, "notes_app")
	blocked.Hold()
	settings["Postgres"] = blocked.Config
	pending := start()
	blocked.Wait(t)
	check(t, pending.cmd.Process.Signal(syscall.SIGTERM))
	err = pending.wait(t)
	blocked.Release()
	log := checkLogs(pending)
	if err == nil || !strings.Contains(log, "startup_canceled") || !strings.Contains(log, "postgres_closed") || strings.Contains(log, "users_done") {
		t.Fatal("initialization did not stop on TERM: ", log)
	}
	noSessions()

	gate := l.pg.Gate(t, "notes_app")
	settings["Postgres"] = gate.Config
	api := start()
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(dir + "/ca.pem")
	check(t, err)
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("missing TLS root")
	}
	client := &http.Client{Timeout: 6 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	defer client.CloseIdleConnections()
	get := func(path, bearer string) reply {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+path, nil)
		if err != nil {
			return reply{err: err}
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		res, err := client.Do(req)
		if err != nil {
			return reply{err: err}
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		return reply{status: res.StatusCode, body: string(body), err: err}
	}
	const path = "/v1/note"
	const title = `{"title":"private"}`
	await(t, "IPv6 listener", func() bool {
		api.running(t)
		conn, err := net.DialTimeout("tcp6", addr, 100*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
	get(path, token).expect(t, 200, title)
	get(path, probe.Marker).expect(t, 401, "unauthorized")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+path, strings.NewReader("{}"))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := client.Do(req)
	check(t, err)
	body, err := io.ReadAll(res.Body)
	check(t, err)
	check(t, res.Body.Close())
	reply{status: res.StatusCode, body: string(body)}.expect(t, 400, "invalid_request")
	execSQL(t, db, "DELETE FROM app.note WHERE space_id=1 AND id=1")
	get("/readyz", "").expect(t, 200, "")
	get(path, token).expect(t, 404, "not_found")
	execSQL(t, db, "INSERT INTO app.note(space_id,id,title) VALUES(1,1,'private')")
	get("/readyz", "").expect(t, 200, "")
	writeKey(time.Now().Add(-time.Second))
	get("/readyz", "").expect(t, 503, "unavailable")
	get("/livez", "").expect(t, 200, "")
	get(path, token).expect(t, 503, "unavailable")
	writeKey(valid)
	get("/readyz", "").expect(t, 200, "")
	get(path, token).expect(t, 200, title)
	execSQL(t, db, "REVOKE SELECT(id) ON app.note FROM notes_app")
	get("/readyz", "").expect(t, 503, "unavailable")
	get(path, token).expect(t, 503, "dependency_unavailable")
	get("/livez", "").expect(t, 200, "")
	execSQL(t, db, "GRANT SELECT(id) ON app.note TO notes_app")
	get("/readyz", "").expect(t, 200, "")
	get(path, token).expect(t, 200, title)

	gate.Hold()
	result := make(chan reply, 1)
	go func() { result <- get(path, token) }()
	gate.Wait(t)
	check(t, api.cmd.Process.Signal(syscall.SIGTERM))
	api.await(t, "phase=stopping")
	idle, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp6", addr, &tls.Config{RootCAs: roots})
	check(t, err)
	defer idle.Close()
	get("/livez", "").expect(t, 200, "")
	get("/readyz", "").expect(t, 503, "unavailable")
	get(path, token).expect(t, 503, "unavailable")
	get("/missing", token).expect(t, 503, "unavailable")
	probe.WaitClosed(t, addr, 2*time.Second)
	select {
	case <-result:
		t.Fatal("admitted read stopped before release")
	case <-time.After(1200 * time.Millisecond):
	}
	assertSQL(t, db, sessions)
	gate.Release()
	(<-result).expect(t, 200, title)
	check(t, api.wait(t))
	noSessions()
	out := checkLogs(api)
	last := -1
	for _, name := range []string{"stopping", "users_done", "postgres_closed", "logger_closing"} {
		index := strings.Index(out, "phase="+name)
		if index <= last {
			t.Fatalf("missing or out-of-order shutdown phase %s", name)
		}
		last = index
	}
}
