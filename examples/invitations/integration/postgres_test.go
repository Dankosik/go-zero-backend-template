//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
)

type invitationTrace struct {
	insert, commit, read time.Time
	pid                  uint32
	expireInsert         bool
}

func (tr *invitationTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	switch {
	case strings.HasPrefix(q.SQL, "INSERT INTO app.invitations"):
		tr.insert, _ = ctx.Deadline()
		tr.pid = c.PgConn().PID()
	case q.SQL == "commit":
		tr.commit, _ = ctx.Deadline()
	case strings.HasPrefix(q.SQL, "SELECT i.id, i.email"):
		tr.read, _ = ctx.Deadline()
	}
	return ctx
}

func (tr *invitationTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if tr.expireInsert && !tr.insert.IsZero() && q.CommandTag.Insert() {
		<-ctx.Done()
	}
}

func TestInvitationsDatabase(t *testing.T) {
	site := newSite(t)
	logs := logtest.NewCollector(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	base := site.App
	cfg := base.Config()
	cfg.MaxConns = 1
	var trace invitationTrace
	cfg.ConnConfig.Tracer = &trace
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("traced pool configuration failed")
	}
	defer db.Close()
	inv := svc.Invitations{DB: db}
	if !inv.Ready(ctx) {
		t.Fatal("application login not ready")
	}
	actor := svc.Actor{TenantID: site.team, PrincipalID: site.account}
	const email = "guest@example.test"
	var initial int
	if err := base.QueryRow(ctx, "SELECT count(*) FROM app.invitations").Scan(&initial); err != nil {
		t.Fatal("observer failed")
	}
	create := handler.CreateInvitationHandler(&svc.ServiceContext{
		MaxBytes: 4096, Create: inv.Create,
		Authorize: func(context.Context, svc.Action) (svc.Actor, error) { return actor, nil },
	})
	timeout := func(t *testing.T, budget time.Duration) {
		t.Helper()
		parent, stop := context.WithTimeout(ctx, budget)
		defer stop()
		req := httptest.NewRequestWithContext(parent, "POST", "/v1/invitations", strings.NewReader(`{"email":"guest@example.test"}`))
		req.Header.Set("Content-Type", "application/json")
		key := uuid.NewString()
		req.Header.Set("Idempotency-Key", fmt.Sprintf("%q", key))
		out := httptest.NewRecorder()
		create.ServeHTTP(out, req)
		if out.Code != 504 || parent.Err() != nil {
			t.Fatalf("want HTTP 504 with live parent, got %d (%v)", out.Code, parent.Err())
		}
		var unchanged bool
		if !strings.Contains(out.Body.String(), `"code":"timeout"`) || out.Header().Get("Location") != "" || !trace.commit.IsZero() ||
			base.QueryRow(ctx, `SELECT count(*)=$1 AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)
				FROM app.invitations`, initial, key).Scan(&unchanged) != nil || !unchanged {
			t.Fatal("pre-commit timeout disclosed a result, attempted commit or changed persisted rows")
		}
	}
	t.Run("acquire", func(t *testing.T) {
		lease, err := db.Acquire(ctx)
		if err != nil {
			t.Fatal("could not reserve the only slot")
		}
		defer lease.Release()
		before := db.Stat().CanceledAcquireCount()
		timeout(t, 625*time.Millisecond)
		if db.Stat().CanceledAcquireCount() <= before || !trace.insert.IsZero() {
			t.Fatal("expected blocked acquisition without SQL")
		}
	})
	t.Run("beforeCommit", func(t *testing.T) {
		trace.expireInsert = true
		defer func() { trace.expireInsert = false }()
		timeout(t, 950*time.Millisecond)
		if trace.insert.IsZero() {
			t.Fatal("expected a successful INSERT before expiration")
		}
	})
	t.Run("reserves", func(t *testing.T) {
		trace = invitationTrace{}
		bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer finish()
		end, _ := bounded.Deadline()
		created, outcome, err := inv.Create(bounded, actor, uuid.NewString(), email)
		if err != nil || created.ID == "" || outcome != "created" || trace.commit.Sub(trace.insert) != 550*time.Millisecond || end.Sub(trace.commit) != 50*time.Millisecond {
			t.Fatal("lost the commit or response reserve")
		}
		var reset bool
		if db.QueryRow(ctx, `SELECT pg_backend_pid()=$1 AND current_setting('lock_timeout')='75ms'
   AND current_setting('statement_timeout')='250ms'`, trace.pid).Scan(&reset) != nil || !reset {
			t.Fatal("write timeouts escaped the transaction or the session was lost")
		}
		short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		defer stop()
		deadline, _ := short.Deadline()
		got, err := inv.Get(short, actor, created.ID)
		if err != nil || got.Email != email || deadline.Sub(trace.read) != 50*time.Millisecond {
			t.Fatal("lost the read response reserve")
		}
		start := time.Now()
		got, err = inv.Get(ctx, actor, created.ID)
		if err != nil || got.ID != created.ID || trace.read.Before(start.Add(450*time.Millisecond)) || trace.read.After(time.Now().Add(450*time.Millisecond)) {
			t.Fatal("read deadline outside its 450ms budget")
		}
	})
	t.Run("readOnly", func(t *testing.T) {
		if _, err := db.Exec(ctx, "SET default_transaction_read_only=on"); err != nil || inv.Ready(ctx) {
			t.Fatal("read-only session admitted a writer")
		}
		if _, err := db.Exec(ctx, "RESET default_transaction_read_only"); err != nil || !inv.Ready(ctx) {
			t.Fatal("writer failed to recover")
		}
	})
	for _, want := range []struct {
		phase, outcome, cause string
		acquired              int
	}{
		{"acquire", "timeout", "deadline", 1},
		{"before_commit", "timeout", "deadline", 0},
		{"commit", "ok", "none", 0},
		{"read", "ok", "none", 0},
	} {
		found := false
		for line := range strings.Lines(logs.String()) {
			var event struct {
				Content, Phase, Outcome, Cause string
				Max, Acquired                  int
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Content == "invitations postgres" &&
				event.Phase == want.phase && event.Outcome == want.outcome && event.Cause == want.cause &&
				event.Max == 1 && event.Acquired == want.acquired {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("missing pool diagnostic %+v", want)
		}
	}
}
