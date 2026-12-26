//go:build integration

package probe_test

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

const faultAPI = "http://127.0.0.1:8084"

type replies struct {
	dest      net.Conn
	hold      atomic.Bool
	seen      chan struct{}
	release   chan struct{}
	forwarded chan error
}

func (f *replies) Write(b []byte) (int, error) {
	if f.hold.Load() {
		select {
		case f.seen <- struct{}{}:
		default:
		}
		<-f.release
		return 0, net.ErrClosed
	}
	return f.dest.Write(b)
}

func relay(t *testing.T) *replies {
	t.Helper()
	listener := listenRelay(t)
	defer listener.Close()
	f := openRelay(t, listener)
	awaitReady(t, faultAPI)
	return f
}

func listenRelay(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 55432})
	if err != nil {
		t.Fatal("database test endpoint unavailable")
	}
	if err := listener.SetDeadline(time.Now().Add(25 * time.Second)); err != nil {
		listener.Close()
		t.Fatal(err)
	}
	t.Log("database endpoint ready")
	return listener
}

func openRelay(t *testing.T, listener *net.TCPListener) *replies {
	t.Helper()
	client, err := listener.Accept()
	if err != nil {
		t.Fatal("no application session")
	}
	db, err := net.DialTimeout("tcp4", "127.0.0.1:5432", time.Second)
	if err != nil {
		client.Close()
		t.Fatal("database connection unavailable")
	}
	f := &replies{dest: client, seen: make(chan struct{}, 1), release: make(chan struct{}), forwarded: make(chan error, 1)}
	var workers sync.WaitGroup
	workers.Go(func() { _, _ = io.Copy(db, client) })
	workers.Go(func() {
		_, err := io.Copy(f, db)
		f.forwarded <- err
	})
	t.Cleanup(func() {
		close(f.release)
		client.Close()
		db.Close()
		workers.Wait()
	})
	return f
}

func (f *replies) observed(t *testing.T) {
	t.Helper()
	select {
	case <-f.seen:
	case <-time.After(time.Second):
		t.Fatal("no database reply withheld")
	}
}

func TestDelayedRead(t *testing.T) {
	f := relay(t)
	admin := session(t, "postgres")
	f.hold.Store(true)
	start := time.Now()
	r := request(t.Context(), faultAPI, "/v1/notes/get", `{"id":2}`)
	if time.Since(start) > time.Second {
		t.Fatal("delayed SQL result escaped request deadline")
	}
	f.observed(t)
	r.expect(t, 504, "timeout")
	assertSQL(t, admin, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app' AND state='active')")
	get(t.Context(), faultAPI, "/livez").expect(t, 200, "")
}

func commitBarrier(t *testing.T, operator *pgx.Conn, table string) {
	t.Helper()
	execSQL(t, operator, `CREATE FUNCTION app.commit_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
    PERFORM set_config('lock_timeout','2s',true);
    PERFORM pg_advisory_xact_lock(711);
    RETURN NEW;
 END;
 $$;
 CREATE CONSTRAINT TRIGGER commit_barrier AFTER INSERT ON app.`+table+` DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.commit_barrier();`)
	execSQL(t, operator, "SELECT pg_advisory_lock(711)")
	t.Cleanup(func() {
		execCleanupSQL(t, operator, "SELECT pg_advisory_unlock(711)")
		execCleanupSQL(t, operator, "DROP TRIGGER IF EXISTS commit_barrier ON app."+table+"; DROP FUNCTION IF EXISTS app.commit_barrier()")
	})
}

func observeCommit(t *testing.T, observer *pgx.Conn, blocker uint32, role string) {
	t.Helper()
	pgtest.AwaitSQL(t, observer, time.Second, time.Millisecond,
		`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename=$2 AND state='active' AND lower(query)='commit' AND $1=ANY(pg_blocking_pids(pid)))`,
		blocker, role)
}

func uncertain(t *testing.T, id int, unfinished bool) {
	t.Helper()
	reqCtx, cancelReq := context.WithCancel(t.Context())
	f := relay(t)
	operator := session(t, "postgres")
	observer := session(t, "postgres")
	execSQL(t, operator, "INSERT INTO app.note(space_id,id,title) VALUES(1,$1,'prior')", id)
	commitBarrier(t, operator, "edit")
	body := change(id, 1, id, "persisted")
	result := make(chan reply, 1)
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		wg.Wait()
	}()
	wg.Go(func() { result <- request(reqCtx, faultAPI, rename, body) })
	observeCommit(t, observer, operator.PgConn().PID(), "notes_app")
	f.hold.Store(true)
	if unfinished {
		if err := f.dest.Close(); err != nil {
			t.Fatal("could not sever the client side of the session")
		}
		(<-result).expect(t, 500, "outcome_unknown")
		assertSQL(t, observer, "SELECT NOT EXISTS(SELECT FROM app.edit WHERE note_id=$1)", id)
		wg.Go(func() { result <- request(reqCtx, replica, rename, body) })
		held(t, observer, "notes_app", 2)
	}
	assertSQL(t, operator, "SELECT pg_advisory_unlock(711)")
	if unfinished {
		(<-result).expect(t, 200, `{"revision":2}`)
	} else {
		f.observed(t)
		assertSQL(t, observer, "SELECT EXISTS(SELECT FROM app.edit WHERE note_id=$1)", id)
		(<-result).expect(t, 500, "outcome_unknown")
	}
	assertSQL(t, observer, `SELECT title='persisted' AND revision=2 AND (SELECT count(*)=1 FROM app.edit WHERE note_id=$1) FROM app.note WHERE space_id=1 AND id=$1`, id)
	execSQL(t, operator, "DROP TRIGGER commit_barrier ON app.edit; DROP FUNCTION app.commit_barrier()")
}

func TestCommitLoss(t *testing.T) { uncertain(t, 30, false) }
func TestInFlight(t *testing.T)   { uncertain(t, 31, true) }

func TestReconcile(t *testing.T) {
	const restarted = "http://127.0.0.1:8085"
	awaitReady(t, restarted)
	request(t.Context(), restarted, rename, change(30, 1, 30, "persisted")).expect(t, 200, `{"revision":2}`)
	request(t.Context(), restarted, rename, change(30, 1, 30, "changed")).expect(t, 422, "idempotency_payload_mismatch")
	observer := session(t, "postgres")
	assertSQL(t, observer, `SELECT revision=2 AND title='persisted' AND (SELECT count(*)=1 FROM app.edit WHERE note_id=30) FROM app.note WHERE space_id=1 AND id=30`)
}
