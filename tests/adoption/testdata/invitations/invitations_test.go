package invitations

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/invitations/internal/handler"
	"example.com/backend/tests/adoption/testdata/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/rest"
)

func TestAppRoleCanConfirmButCannotRegisterEmployees(t *testing.T) {
	pool := identitytest.Pool(t)
	const auth = "../../../../internal/platform/identity/browser/"
	identitytest.Apply(t, pool, auth+"attempts.sql", auth+"schema.sql", "schema.sql")
	grants, err := os.ReadFile("grants.sql")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil {
			t.Error(err)
		}
	}()
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_app"
	_, err = tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+";"+
		strings.ReplaceAll(string(grants), `:"app_role"`, role)+
		"INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'employee'); SET LOCAL ROLE "+role)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := tx.Exec(ctx, `INSERT INTO confirmations(account_id, value)
		SELECT account_id, 5 FROM employees WHERE issuer = 'issuer' AND subject = 'employee'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("app did not confirm the linked employee: %v", err)
	}
	_, err = tx.Exec(ctx, "INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'new-customer')")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
		t.Fatalf("expected insufficient privilege for employee registration, got %v", err)
	}
}

func TestEmployeeMatchRequiresExactPair(t *testing.T) {
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, "schema.sql")
	ctx := t.Context()
	const issuer = "https://id.example/realms/invitations"
	id := uuid.New()
	if _, err := pool.Exec(ctx, "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'Employee')", id, issuer); err != nil {
		t.Fatal(err)
	}
	resolve := employees(pool)
	for _, login := range []bool{true, false} {
		for _, pair := range [][2]string{{issuer + "/other", "Employee"}, {issuer, "employee"}, {issuer, "new-customer"}} {
			if got, err := resolve(ctx, pair[0], pair[1], login); !errors.Is(err, browser.ErrForbidden) || got != uuid.Nil {
				t.Fatalf("unlinked pair %q on login=%v returned %s, %v", pair, login, got, err)
			}
		}
		if got, err := resolve(ctx, issuer, "Employee", login); err != nil || got != id {
			t.Fatalf("linked pair on login=%v returned %s, %v", login, got, err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM employees").Scan(&count); err != nil || count != 1 {
		t.Fatalf("employee count %d, %v", count, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE employees RENAME TO unavailable"); err != nil {
		t.Fatal(err)
	}
	if got, err := resolve(ctx, issuer, "Employee", true); err == nil || errors.Is(err, browser.ErrForbidden) || got != uuid.Nil {
		t.Fatalf("missing table was not reported as a storage error, got %s, %v", got, err)
	}
}

func TestConfirmFailsClosedWithoutSessionMiddleware(t *testing.T) {
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, MaxBytes: 256, TimeoutMillis: 1000}
	server, err := web.New("invitations", c, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{MaxBytes: c.MaxBytes})
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	const payload = `{"value":5}`
	body := strings.NewReader(payload)
	r := httptest.NewRequest(http.MethodPost, "/v1/confirm", body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Account-ID", "217485ff-fde7-47a5-b473-b9a91a1eb971")
	w := httptest.NewRecorder()
	router.Serve(w, r)
	if w.Code != http.StatusUnauthorized || body.Len() != len(payload) {
		t.Fatalf("status %d, read %d bytes without a verified account", w.Code, len(payload)-body.Len())
	}
}
