//go:build integration

package probe_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/tests/fixtures/probe"
)

func (c *invitationsClient) submit(t *testing.T, ctx context.Context, key string) <-chan reply {
	t.Helper()
	done := make(chan reply, 1)
	var workers sync.WaitGroup
	workers.Go(func() { done <- c.request(ctx, invitationsPath, key, invitationEmail) })
	t.Cleanup(workers.Wait)
	return done
}

func (c *invitationsClient) refusedAcquire(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	c.request(ctx, invitationsPath, uuid.New().String(), invitationEmail).expect(t, 503, "dependency_unavailable")
}

const blockedInsert = `SELECT count(*)=1 FROM pg_stat_activity WHERE usename='invitations_app'
	AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid)) AND query ILIKE '%INSERT INTO app.invitations%'`

func TestInvitationsSaturation(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	observer, blocker := invitationAdmin(t), invitationAdmin(t)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.invitations IN SHARE MODE")
	defer execCleanupSQL(t, blocker, "ROLLBACK")
	var count int
	if err := observer.QueryRow(t.Context(), "SELECT count(*) FROM app.invitations").Scan(&count); err != nil {
		t.Fatal("cannot read original invitation count")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := c.submit(t, ctx, uuid.New().String())
	held(t, observer, "invitations_app", 1)
	c.refusedAcquire(t)
	assertSQL(t, observer, blockedInsert, blocker.PgConn().PID())
	cancel()
	if r := <-done; r.status != 0 || !errors.Is(r.err, context.Canceled) {
		t.Fatal("expected caller cancellation before commit")
	}
	waitForSQL(t, observer, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='invitations_app' AND xact_start IS NOT NULL)`)
	execSQL(t, blocker, "ROLLBACK")
	assertSQL(t, observer, "SELECT count(*)=$1 AND (SELECT count(*)=$1 FROM app.request_receipt) FROM app.invitations", count)
	c.ready(t)
	c.createAnother(t, observer)
}

func TestInvitationsDelayedConnect(t *testing.T) {
	listener := listenRelay(t)
	defer listener.Close()
	f := openRelay(t, listener)
	c := invitationClient(t)
	c.ready(t)
	observer := invitationAdmin(t)
	assertSQL(t, observer, "SELECT pg_terminate_backend(pid,2000) FROM pg_stat_activity WHERE usename='invitations_app'")
	select {
	case err := <-f.forwarded:
		if err != nil {
			t.Fatal("failed to forward the initial session's final reply")
		}
	case <-time.After(time.Second):
		t.Fatal("relay did not finish forwarding the initial session")
	}
	if err := f.dest.Close(); err != nil {
		t.Fatal("could not retire the initial session")
	}
	c.request(t.Context(), "/readyz", "", "").expect(t, 503, "unavailable")
	c.refusedAcquire(t)
	assertSQL(t, observer, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='invitations_app')")
	openRelay(t, listener)
	c.ready(t)
	c.createAnother(t, observer)
}

func TestInvitationsTerm(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	tr, ok := c.http.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("unexpected transport type %T", c.http.Transport)
	}
	idle, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", "127.0.0.1:8443", &tls.Config{
		RootCAs: tr.TLSClientConfig.RootCAs, NextProtos: []string{"h2", "http/1.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	if protocol := idle.ConnectionState().NegotiatedProtocol; protocol != "http/1.1" {
		t.Fatalf("unexpected TLS application protocol %q before drain", protocol)
	}
	pid := appPID(t)
	observer, blocker := invitationAdmin(t), invitationAdmin(t)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.invitations IN SHARE MODE")
	defer execCleanupSQL(t, blocker, "ROLLBACK")
	first, late := uuid.New().String(), uuid.New().String()
	done := c.submit(t, t.Context(), first)
	held(t, observer, "invitations_app", 1)
	anonymous := invitationsClient{http: c.http}
	anonymous.request(t.Context(), invitationsPath, late, "invalid").expect(t, 401, "unauthorized")
	if syscall.Kill(pid, syscall.SIGTERM) != nil {
		t.Fatal("could not signal Invitations")
	}
	drainCtx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	pending := errors.New("drain not yet active")
	drained, err := backoff.Retry(drainCtx, func() (reply, error) {
		r := anonymous.request(drainCtx, invitationsPath, late, "invalid")
		if r.err != nil {
			return reply{}, backoff.Permanent(fmt.Errorf("expected HTTP 503 or 401 while draining, got %d (%T)", r.status, r.err))
		}
		if r.status == http.StatusServiceUnavailable {
			return r, nil
		}
		if r.status != http.StatusUnauthorized {
			return reply{}, backoff.Permanent(fmt.Errorf("expected HTTP 503 or 401 while draining, got %d", r.status))
		}
		r.expect(t, http.StatusUnauthorized, "unauthorized")
		return reply{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal(err)
	}
	drained.expect(t, http.StatusServiceUnavailable, "unavailable")
	c.request(t.Context(), "/readyz", "", "").expect(t, 503, "unavailable")
	c.request(t.Context(), "/livez", "", "").expect(t, 200, "")
	c.request(t.Context(), invitationsPath, late, invitationEmail).expect(t, 503, "unavailable")
	assertSQL(t, observer, blockedInsert, blocker.PgConn().PID())
	execSQL(t, blocker, "ROLLBACK")
	if r := <-done; r.status != 201 || r.err != nil {
		t.Fatalf("admitted write did not finish during drain: HTTP %d (%T)", r.status, r.err)
	}
	assertSQL(t, observer, `SELECT count(*)=1 AND bool_and(idempotency_key=$1 AND email=$3)
		FROM app.request_receipt JOIN app.invitations ON id::text=response->>'id'
		WHERE idempotency_key IN ($1,$2)`, first, late, invitationEmail)
	if err := idle.SetReadDeadline(time.Now().Add(6 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := idle.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("idle TLS connection survived drain")
	}
}

func TestInvitationsDelayedRead(t *testing.T) {
	listener := listenRelay(t)
	defer listener.Close()
	f := openRelay(t, listener)
	c := invitationClient(t)
	c.ready(t)
	observer, blocker := invitationAdmin(t), invitationAdmin(t)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.invitations IN ACCESS EXCLUSIVE MODE")
	reqCtx, cancelReq := context.WithCancel(t.Context())
	done := make(chan reply, 1)
	var workers sync.WaitGroup
	workers.Go(func() { done <- c.request(reqCtx, invitationsPath+"/"+uuid.New().String(), "", "") })
	defer func() {
		cancelReq()
		execCleanupSQL(t, blocker, "ROLLBACK")
		workers.Wait()
	}()
	held(t, observer, "invitations_app", 1)
	f.hold.Store(true)
	execSQL(t, blocker, "ROLLBACK")
	f.observed(t)
	(<-done).expect(t, 504, "timeout")
}

func TestInvitationsCommitLoss(t *testing.T) {
	listener := listenRelay(t)
	defer listener.Close()
	f := openRelay(t, listener)
	c := invitationClient(t)
	c.ready(t)
	operator, observer := invitationAdmin(t), invitationAdmin(t)
	commitBarrier(t, operator, "invitations")
	var count int
	if err := observer.QueryRow(t.Context(), "SELECT count(*) FROM app.invitations").Scan(&count); err != nil {
		t.Fatal("cannot read original invitation count")
	}
	done := c.submit(t, t.Context(), lostKey)
	observeCommit(t, observer, operator.PgConn().PID(), "invitations_app")
	f.hold.Store(true)
	assertSQL(t, operator, "SELECT pg_advisory_unlock(711)")
	f.observed(t)
	assertSQL(t, observer, "SELECT count(*)=$1 AND (SELECT count(*)=$1 FROM app.request_receipt) FROM app.invitations", count+1)
	assertSQL(t, observer, `SELECT count(*)=1 AND bool_and(email=$2) FROM app.invitations
		JOIN app.request_receipt ON id::text=response->>'id' WHERE idempotency_key=$1`, lostKey, invitationEmail)
	(<-done).expect(t, 500, "outcome_unknown")
	execSQL(t, operator, "DROP TRIGGER commit_barrier ON app.invitations; DROP FUNCTION app.commit_barrier()")
}

func TestInvitationRecovery(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	var id string
	var count int
	if err := admin.QueryRow(ctx, `SELECT response->>'id', (SELECT count(*) FROM app.invitations)
		FROM app.request_receipt WHERE idempotency_key=$1`, lostKey).Scan(&id, &count); err != nil {
		t.Fatal("missing decision after commit reply loss")
	}
	checkDecision(t, admin, lostKey, id)
	path := invitationsPath + "/" + id
	recoverOriginal := func() {
		t.Helper()
		c.request(ctx, invitationsPath, lostKey, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, id))
		c.request(ctx, path, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, id, invitationEmail))
	}
	recoverOriginal()
	c.request(ctx, invitationsPath, lostKey, "changed@example.test").expect(t, 422, "idempotency_payload_mismatch")
	recoverOriginal()
	checkDecision(t, admin, lostKey, id)
	assertSQL(t, admin, "SELECT count(*)=$1 AND (SELECT count(*)=$1 FROM app.request_receipt) FROM app.invitations", count)
}

func TestInvitationsMarkers(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	admin := invitationAdmin(t)
	execSQL(t, admin, `CREATE SEQUENCE app.signal_count;
		GRANT USAGE ON SEQUENCE app.signal_count TO invitations_app;
		CREATE FUNCTION app.raise_signal() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.email = 'timeout@example.test' THEN
				IF current_setting('lock_timeout') <> '650ms' OR current_setting('statement_timeout') <> '750ms' THEN
					RAISE EXCEPTION 'missing transaction timeouts';
				END IF;
				RAISE EXCEPTION 'fixture canceled statement' USING ERRCODE='57014';
			END IF;
			PERFORM nextval('app.signal_count');
			RAISE EXCEPTION 'discarded invitation fixture' USING DETAIL=NEW.email;
		END; $$;
		CREATE TRIGGER mark BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.raise_signal()`)
	defer execCleanupSQL(t, admin, "DROP TRIGGER IF EXISTS mark ON app.invitations; DROP FUNCTION IF EXISTS app.raise_signal(); DROP SEQUENCE IF EXISTS app.signal_count")
	ctx := t.Context()
	app, err := login(ctx, "invitations", "invitations_app")
	if err != nil {
		t.Fatal("application control login failed")
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = app.Close(cleanCtx)
	}()
	const email = probe.Marker + "@example.test"
	key := uuid.New().String()
	_, err = app.Exec(ctx, `INSERT INTO app.invitations(id,team_id,created_by,email)
		VALUES(gen_random_uuid(),$1,$2,$3)`, team, author, email)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.RaiseException || pg.Detail != email || pg.Message != "discarded invitation fixture" {
		t.Fatal("driver did not receive the marked error")
	}
	c.request(ctx, invitationsPath, key, email).expect(t, 500, "internal")
	timed := uuid.New().String()
	c.request(ctx, invitationsPath, timed, "timeout@example.test").expect(t, 504, "timeout")
	assertSQL(t, admin, `SELECT is_called AND last_value=2 AND NOT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key IN ($1,$2))
		AND NOT EXISTS(SELECT FROM app.invitations WHERE email IN ($3,'timeout@example.test'))
		FROM app.signal_count`, key, timed, email)
	execSQL(t, admin, "DROP TRIGGER mark ON app.invitations; DROP FUNCTION app.raise_signal(); DROP SEQUENCE app.signal_count")
	c.createAnother(t, admin)
}

const collectorOutageKey = "30000000-0000-4000-8000-000000000003"

func TestInvitationsCollectorOutage(t *testing.T) {
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4318})
	if err != nil {
		t.Fatal("collector blackhole unavailable")
	}
	blockedCh := make(chan struct{}, 32)
	release := make(chan struct{})
	var blockedCount atomic.Int64
	var mu sync.Mutex
	var closed bool
	var conns []net.Conn
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			if closed {
				mu.Unlock()
				_ = conn.Close()
				return
			}
			conns = append(conns, conn)
			mu.Unlock()
			wg.Go(func() {
				var peek [1]byte
				if n, err := conn.Read(peek[:]); err == nil && n > 0 {
					blockedCount.Add(1)
					select {
					case blockedCh <- struct{}{}:
					default:
					}
				}
				<-release
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		close(release)
		mu.Lock()
		closed = true
		active := conns
		conns = nil
		mu.Unlock()
		for _, conn := range active {
			_ = conn.Close()
		}
		wg.Wait()
	})
	t.Log("collector endpoint ready")

	c := invitationClient(t)
	c.ready(t)
	select {
	case <-blockedCh:
	case <-time.After(4 * time.Second):
		t.Fatal("telemetry exporter did not attempt a blocked export")
	}

	ctx := t.Context()
	admin := invitationAdmin(t)
	var beforeInv, beforeRec int
	if err := admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.invitations), (SELECT count(*) FROM app.request_receipt)`).Scan(&beforeInv, &beforeRec); err != nil {
		t.Fatal("cannot read pre-outage counts")
	}

	writeStart := time.Now()
	r1 := c.request(ctx, invitationsPath, collectorOutageKey, invitationEmail)
	var created struct {
		ID string `json:"id"`
	}
	if r1.err != nil || r1.status != 201 || json.Unmarshal([]byte(r1.body), &created) != nil || len(created.ID) != 36 {
		t.Fatalf("create during collector outage failed: HTTP %d body=%q err=%v", r1.status, r1.body, r1.err)
	}
	if time.Since(writeStart) > 2*time.Second {
		t.Fatalf("create stalled on blocked collector: %v", time.Since(writeStart))
	}
	c.request(ctx, invitationsPath, collectorOutageKey, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, created.ID))
	c.request(ctx, invitationsPath+"/"+created.ID, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, created.ID, invitationEmail))

	assertSQL(t, admin, `SELECT (SELECT count(*)=$1 FROM app.invitations) AND (SELECT count(*)=$2 FROM app.request_receipt)`, beforeInv+1, beforeRec+1)
	checkDecision(t, admin, collectorOutageKey, created.ID)

	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		if blockedCount.Load() >= 2 {
			return struct{}{}, nil
		}
		return struct{}{}, fmt.Errorf("expected continued blocked export attempts during writes, got %d", blockedCount.Load())
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(2*time.Second)); err != nil {
		t.Fatal(err)
	}

	pid := appPID(t)
	stopStart := time.Now()
	if syscall.Kill(pid, syscall.SIGTERM) != nil {
		t.Fatal("could not signal Invitations during collector outage")
	}
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return struct{}{}, nil
		}
		return struct{}{}, fmt.Errorf("process did not exit within 4s while collector remained blocked (%v)", time.Since(stopStart))
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(4*time.Second)); err != nil {
		t.Fatal(err)
	}
}
