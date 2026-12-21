//go:build messaging

package e2e_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/broker"

	"github.com/jackc/pgx/v5"
)

func TestMessagingReadiness(t *testing.T) {
	l := newLab(t)
	t.Run("orders replay", func(t *testing.T) {
		db := l.admin(t, "orders")
		assertSQL(t, db, "SELECT NOT EXISTS(TABLE app.draft_request)")
		l.peer.stop(t)
		cfg := l.pg.Config("orders_app")
		addr, orders := l.startOrders(t, cfg, nil)
		defer orders.stop(t)
		status := func(want int) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/readyz", nil)
			check(t, err)
			res, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
			check(t, err)
			check(t, res.Body.Close())
			if res.StatusCode != want {
				t.Fatalf("GET /readyz = %d, want %d", res.StatusCode, want)
			}
		}
		status(http.StatusOK)
		execSQL(t, db, `REVOKE SELECT ON app.draft_request FROM orders_app;
            GRANT SELECT (comparison_version, intent, response_version, http_status, response,
                          tenant_id, principal_id, idempotency_key) ON app.draft_request TO orders_app`)
		app, err := pgx.Connect(t.Context(), l.pg.DSN("orders_app"))
		check(t, err)
		defer app.Close(t.Context())
		check(t, app.Ping(t.Context()))
		status(http.StatusServiceUnavailable)
		path := l.ordersConfig(t, cfg, freeAddr(t))
		failed := l.start(t, "orders", nil, "-f", path)
		if failed.wait(t) == nil {
			t.Fatal("API accepted missing replay filter permission at startup")
		}
		execSQL(t, db, "GRANT SELECT ON app.draft_request TO orders_app")
		status(http.StatusOK)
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
