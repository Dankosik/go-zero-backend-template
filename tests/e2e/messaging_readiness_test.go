//go:build integration

package e2e_test

import (
	"net/http"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/probe"

	"github.com/jackc/pgx/v5"
)

func TestMessagingReadiness(t *testing.T) {
	t.Parallel()
	l := newLab(t)
	t.Run("orders replay", func(t *testing.T) {
		db := l.admin(t, "orders")
		assertSQL(t, db, "SELECT NOT EXISTS(TABLE app.draft_request)")
		ctx := t.Context()
		cfg := l.pg.Config("orders_app")
		addr, orders := l.startOrders(t, cfg, nil)
		defer orders.stop(t)
		status := func(want int) {
			t.Helper()
			for path, code := range map[string]int{"/livez": http.StatusOK, "/readyz": want} {
				res := probe.Get(ctx, "http://"+addr+path, 4096)
				check(t, res.Err)
				if res.Status != code {
					t.Fatalf("GET %s = %d, want %d", path, res.Status, code)
				}
			}
		}
		status(http.StatusOK)
		assertSQL(t, db, "SELECT NOT EXISTS(TABLE app.draft_request)")
		saved := request(ctx, addr, key, draftBody)
		saved.expect(t, 201, "draftId")
		execSQL(t, db, "REVOKE INSERT ON app.draft_request FROM orders_app")
		status(http.StatusOK)
		request(ctx, addr, key, draftBody).expect(t, 201, saved.body)
		request(ctx, addr, nextKey, draftBody).expect(t, 503, "dependency_unavailable")
		assertSQL(t, db, `SELECT (SELECT count(*)=1 FROM app.order_draft)
			AND (SELECT count(*)=1 FROM app.draft_request) AND (SELECT count(*)=2 FROM app.river_job)`)
		execSQL(t, db, "GRANT INSERT ON app.draft_request TO orders_app")
		request(ctx, addr, nextKey, draftBody).expect(t, 201, "draftId")

		l.peer.stop(t)
		status(http.StatusOK)
		execSQL(t, db, `REVOKE SELECT ON app.draft_request FROM orders_app;
            GRANT SELECT (comparison_version, intent, response_version, http_status, response,
                          tenant_id, principal_id, idempotency_key) ON app.draft_request TO orders_app`)
		app, err := pgx.Connect(t.Context(), l.pg.DSN("orders_app"))
		check(t, err)
		defer app.Close(t.Context())
		check(t, app.Ping(t.Context()))
		status(http.StatusServiceUnavailable)
		request(ctx, addr, key, draftBody).expect(t, 503, "dependency_unavailable")
		path := l.ordersConfig(t, cfg, freeAddr(t))
		failed := l.start(t, "orders", nil, "-f", path)
		if failed.wait(t) == nil {
			t.Fatal("API accepted missing replay filter permission at startup")
		}
		execSQL(t, db, "GRANT SELECT ON app.draft_request TO orders_app")
		status(http.StatusOK)
		request(ctx, addr, key, draftBody).expect(t, 201, saved.body)
	})
	t.Run("orders worker binding", func(t *testing.T) {
		db := l.admin(t, "orders")
		execSQL(t, db, "REVOKE SELECT (event_id) ON app.draft_request FROM orders_worker")
		failed := l.startRelay(t, nil)
		if failed.wait(t) == nil || !strings.Contains(failed.output(t), "job_access_check_failed") {
			t.Fatal("worker accepted missing publication binding filter permission")
		}
	})
	t.Run("audit quarantine", func(t *testing.T) {
		db := l.admin(t, "audit")
		cfg := l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber)
		for _, grant := range []string{"SELECT", "UPDATE (last_seen_at)", "UPDATE (attempt_count)"} {
			t.Run(grant, func(t *testing.T) {
				execSQL(t, db, "REVOKE "+grant+" ON app.inbox_quarantine FROM audit_worker")
				defer execSQL(t, db, "GRANT "+grant+" ON app.inbox_quarantine TO audit_worker")
				failed := l.start(t, "audit", nil, "-f", cfg)
				if failed.wait(t) == nil || strings.Contains(failed.output(t), "audit_ready") {
					t.Fatal("subscriber accepted missing quarantine permission")
				}
			})
		}
		audit := l.start(t, "audit", nil, "-f", cfg)
		audit.await(t, "audit_ready")
		audit.stop(t)
	})
}
