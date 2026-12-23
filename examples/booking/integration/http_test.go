//go:build integration

package booking_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/booking"
	bookingsite "example.com/backend/examples/booking/site"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestBookingBrowserReadOnlyContract(t *testing.T) {
	setupDatabase(t)
	owner := identitytest.Pool(t)
	const sqlDir = "internal/platform/identity/browser/"
	identitytest.Apply(t, owner, sqlDir+"schema.sql", sqlDir+"attempts.sql", "examples/booking/migrations/00001_booking.sql")

	schema := owner.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_browser_ro"
	_, err := owner.Exec(t.Context(), "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_attempts, identity_sessions TO "+role+
		"; GRANT SELECT, INSERT ON customers TO "+role+
		"; GRANT SELECT ON reservations, office_staff TO "+role)
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = owner.Exec(ctx, "DROP OWNED BY "+role+"; DROP ROLE "+role)
	})
	roleCfg := owner.Config().Copy()
	roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		return err
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), roleCfg)
	check(t, err)
	t.Cleanup(pool.Close)

	p, trust := issuer(t)
	key := make([]byte, 32)
	_, err = rand.Read(key)
	check(t, err)
	cfg := browser.Config{
		Origin: origin, ClientID: "booking-web", Audience: "booking-api", Scope: "booking.read",
		ClientSecret: identitytest.Secret, Now: p.Now, ActiveKey: "v1", Keys: map[string][]byte{"v1": key},
		IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour, AttemptTTL: time.Minute,
		RefreshBefore: time.Minute, RefreshTimeout: time.Second,
	}
	app, err := bookingsite.New(local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 8, TimeoutMillis: 2000, MaxBytes: 4096,
	}, cfg, trust, pool)
	check(t, err)
	site, err := rest.NewServerless(app.Routes)
	check(t, err)

	countRows := func() int {
		t.Helper()
		var n int
		check(t, owner.QueryRow(t.Context(), "SELECT count(*) FROM reservations").Scan(&n))
		return n
	}

	assertProblem := func(w *httptest.ResponseRecorder, status int, code, allow string) {
		t.Helper()
		if w.Code != status ||
			w.Header().Get("Content-Type") != "application/problem+json" ||
			w.Header().Get("Cache-Control") != "no-store" ||
			w.Header().Get("Location") != "" ||
			w.Header().Get("Allow") != allow {
			t.Fatalf("got status=%d headers=%v body=%q, want %d %s allow=%q", w.Code, w.Header(), w.Body.String(), status, code, allow)
		}
		var body struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		check(t, json.Unmarshal(w.Body.Bytes(), &body))
		if body.Status != status || body.Code != code {
			t.Fatalf("problem=%+v, want %d %s", body, status, code)
		}
	}

	postAttempt := func(cookie *http.Cookie, csrf string) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, reservations, strings.NewReader(`{"room":"R2"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
		if cookie != nil {
			r.AddCookie(cookie)
			r.Header.Set("Origin", origin)
			r.Header.Set("X-Csrf-Token", csrf)
		}
		return r
	}

	unauthPost := httptest.NewRecorder()
	site.Serve(unauthPost, postAttempt(nil, ""))
	assertProblem(unauthPost, http.StatusNotFound, "not_found", "")

	unauthDelCollection := httptest.NewRecorder()
	site.Serve(unauthDelCollection, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, reservations, http.NoBody))
	assertProblem(unauthDelCollection, http.StatusNotFound, "not_found", "")

	unauthDelCount := httptest.NewRecorder()
	site.Serve(unauthDelCount, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, operation, http.NoBody))
	assertProblem(unauthDelCount, http.StatusMethodNotAllowed, "method_not_allowed", http.MethodGet)

	unknown := httptest.NewRecorder()
	site.Serve(unknown, get(t, "/v1/unknown", nil))
	assertProblem(unknown, http.StatusNotFound, "not_found", "")

	unauthCount := httptest.NewRecorder()
	site.Serve(unauthCount, get(t, operation, nil))
	assertProblem(unauthCount, http.StatusUnauthorized, "unauthorized", "")

	cookie := sessionCookie(t, expect(t, site.Serve, callback(t, site.Serve, p, "device-browser"), http.StatusSeeOther))
	sessRec := expect(t, site.Serve, get(t, "/auth/session", cookie), http.StatusOK)
	var sess struct {
		AccountID uuid.UUID `json:"accountId"`
		CSRF      string    `json:"csrfToken"`
	}
	check(t, json.Unmarshal(sessRec.Body.Bytes(), &sess))
	if sess.AccountID == uuid.Nil || sess.CSRF == "" {
		t.Fatalf("missing session fields: %+v", sess)
	}

	noStaffCount := httptest.NewRecorder()
	site.Serve(noStaffCount, get(t, operation, cookie))
	assertProblem(noStaffCount, http.StatusForbidden, "forbidden", "")

	var ownID, managedID, hiddenSameOfficeID, hiddenOtherOfficeID string
	check(t, owner.QueryRow(t.Context(), `WITH peer_west AS (
		INSERT INTO customers (issuer, subject) VALUES ($1, 'peer-west') RETURNING account_id
	), peer_east AS (
		INSERT INTO customers (issuer, subject) VALUES ($1, 'peer-east') RETURNING account_id
	), staff AS (
		INSERT INTO office_staff (customer_id, office, rooms, manages)
		VALUES ($2, 'west', '{R1,R2}', '{R3}')
		RETURNING customer_id
	), r_own AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT customer_id, 'west', 'R1', gen_random_uuid() FROM staff RETURNING reservation_id
	), r_managed AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'west', 'R3', gen_random_uuid() FROM peer_west RETURNING reservation_id
	), r_hidden_west AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'west', 'R2', gen_random_uuid() FROM peer_west RETURNING reservation_id
	), r_hidden_east AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'east', 'R1', gen_random_uuid() FROM peer_east RETURNING reservation_id
	) SELECT
		(SELECT reservation_id::text FROM r_own),
		(SELECT reservation_id::text FROM r_managed),
		(SELECT reservation_id::text FROM r_hidden_west),
		(SELECT reservation_id::text FROM r_hidden_east)`, p.Issuer, sess.AccountID).
		Scan(&ownID, &managedID, &hiddenSameOfficeID, &hiddenOtherOfficeID))

	if countRows() != 4 {
		t.Fatalf("seeded %d reservations, want 4", countRows())
	}

	countRec := expect(t, site.Serve, get(t, operation, cookie), http.StatusOK)
	if countRec.Header().Get("Cache-Control") != "no-store" || countRec.Body.String() != `{"count":1}` {
		t.Fatalf("count = %q headers=%v, want count=1", countRec.Body.String(), countRec.Header())
	}

	badQuery := httptest.NewRecorder()
	site.Serve(badQuery, get(t, operation+"?office=east", cookie))
	assertProblem(badQuery, http.StatusBadRequest, "invalid_request", "")

	badKey := get(t, operation, cookie)
	badKey.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	badKeyRec := httptest.NewRecorder()
	site.Serve(badKeyRec, badKey)
	assertProblem(badKeyRec, http.StatusBadRequest, "invalid_request", "")

	for _, tc := range []struct {
		id, room string
	}{
		{ownID, "R1"},
		{managedID, "R3"},
	} {
		rec := expect(t, site.Serve, get(t, reservations+"/"+tc.id, cookie), http.StatusOK)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		check(t, json.Unmarshal(rec.Body.Bytes(), &got))
		if got.ID != tc.id || got.Room != tc.room || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("GET %s got %+v headers=%v", tc.id, got, rec.Header())
		}
	}

	for _, hidden := range []string{hiddenSameOfficeID, hiddenOtherOfficeID, uuid.NewString()} {
		rec := httptest.NewRecorder()
		site.Serve(rec, get(t, reservations+"/"+hidden, cookie))
		assertProblem(rec, http.StatusNotFound, "not_found", "")
		if strings.Contains(rec.Body.String(), hidden) {
			t.Fatalf("404 leaked reservation ID %s", hidden)
		}
	}

	signedInPost := httptest.NewRecorder()
	site.Serve(signedInPost, postAttempt(cookie, sess.CSRF))
	assertProblem(signedInPost, http.StatusNotFound, "not_found", "")
	if countRows() != 4 {
		t.Fatalf("browser POST mutated reservations: got %d rows, want 4", countRows())
	}

	delByID := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, reservations+"/"+ownID, http.NoBody)
	delByID.AddCookie(cookie)
	delByIDRec := httptest.NewRecorder()
	site.Serve(delByIDRec, delByID)
	assertProblem(delByIDRec, http.StatusMethodNotAllowed, "method_not_allowed", http.MethodGet)

	_, err = owner.Exec(t.Context(), "UPDATE office_staff SET rooms = '{}', manages = '{}' WHERE customer_id = $1", sess.AccountID)
	check(t, err)
	for _, revoked := range []string{ownID, managedID} {
		rec := httptest.NewRecorder()
		site.Serve(rec, get(t, reservations+"/"+revoked, cookie))
		assertProblem(rec, http.StatusNotFound, "not_found", "")
	}
	if rec := expect(t, site.Serve, get(t, operation, cookie), http.StatusOK); rec.Body.String() != `{"count":0}` {
		t.Fatalf("count after room revocation = %q, want 0", rec.Body.String())
	}

	_, err = owner.Exec(t.Context(), "DELETE FROM office_staff WHERE customer_id = $1", sess.AccountID)
	check(t, err)
	revokedStaff := httptest.NewRecorder()
	site.Serve(revokedStaff, get(t, operation, cookie))
	assertProblem(revokedStaff, http.StatusForbidden, "forbidden", "")

	logout := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/auth/logout", http.NoBody)
	logout.Header.Set("Origin", origin)
	logout.AddCookie(cookie)
	expect(t, site.Serve, logout, http.StatusNoContent)

	afterLogout := httptest.NewRecorder()
	site.Serve(afterLogout, get(t, operation, cookie))
	assertProblem(afterLogout, http.StatusUnauthorized, "unauthorized", "")
}

func TestBookingProtectedHTTPBoundary(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app"},
		Dir: "../migrations", VerifyFile: "../verify.sql",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 2 {
		t.Fatalf("applied %d booking migrations, want 2", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(context.Background())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH people AS (
		INSERT INTO app.customers (issuer, subject)
		SELECT $1, name FROM unnest('{employee,manager,visitor,inactive}'::text[]) name
		RETURNING account_id, subject
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, office, rooms, manages FROM people JOIN (VALUES
			('employee', 'west', '{R1,R2}'::text[], '{}'::text[]),
			('manager', 'west', '{R2}', '{R1}'),
			('visitor', 'east', '{R3}', '{R1}')
		) grants(subject, office, rooms, manages) USING (subject)`, p.Issuer)
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir))

	const maxBytes = 256
	tlsCfg := web.TLS{
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}
	api, err := booking.NewProtectedAPI(ctx, booking.ProtectedAPIConfig{
		Server:  local.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: maxBytes, MaxConcurrent: 8},
		TLS:     tlsCfg,
		Profile: identity.Profile{ClientID: "booking-web", Audience: "booking-api"},
		Scope:   "booking.read",
		Trust:   trust,
		Pool:    appPool,
	})
	check(t, err)
	defer api.Routes.Stop()
	routes, err := rest.NewServerless(api.Routes)
	check(t, err)
	cert, err := tls.LoadX509KeyPair(tlsCfg.CertFile, tlsCfg.KeyFile)
	check(t, err)
	httpsSrv := httptest.NewUnstartedServer(http.HandlerFunc(routes.Serve))
	httpsSrv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	httpsSrv.StartTLS()
	defer httpsSrv.Close()

	caBytes, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caBytes) {
		t.Fatal("invalid test CA")
	}
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		},
	}
	defer client.CloseIdleConnections()

	baseURL := httpsSrv.URL
	resp, err := client.Get(baseURL + "/readyz")
	check(t, err)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz = %d, want 200", resp.StatusCode)
	}

	countRows := func() int {
		t.Helper()
		var n int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.reservations").Scan(&n))
		return n
	}

	doProblem := func(req *http.Request, wantStatus int, wantCode, wantAllow string) http.Header {
		t.Helper()
		resp, reqErr := client.Do(req)
		check(t, reqErr)
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		check(t, readErr)
		if resp.StatusCode != wantStatus {
			t.Fatalf("%s %s = %d %q, want %d %s", req.Method, req.URL.RequestURI(), resp.StatusCode, body, wantStatus, wantCode)
		}
		if resp.Header.Get("Content-Type") != "application/problem+json" ||
			resp.Header.Get("Cache-Control") != "no-store" ||
			resp.Header.Get("Location") != "" ||
			resp.Header.Get("Allow") != wantAllow ||
			resp.Header.Get("Traceparent") == "" {
			t.Fatalf("%s %s headers = %v, want problem/no-store/traceparent/allow=%q", req.Method, req.URL.RequestURI(), resp.Header, wantAllow)
		}
		if wantStatus == http.StatusUnauthorized && resp.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("%s %s missing Bearer challenge: %v", req.Method, req.URL.RequestURI(), resp.Header)
		}
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
			Title  string `json:"title"`
		}
		check(t, json.Unmarshal(body, &problem, json.RejectUnknownMembers(true)))
		if problem.Status != wantStatus || problem.Code != wantCode {
			t.Fatalf("%s %s problem = %+v, want %d %s", req.Method, req.URL.RequestURI(), problem, wantStatus, wantCode)
		}
		return resp.Header
	}

	readTok := func(sub string) string {
		return p.Access(t, sub, "dev", "booking-api")
	}
	writeTok := func(sub string) string {
		return p.SignAccess(t, map[string]any{"sub": sub, "scope": "booking.read booking.write"})
	}
	newReq := func(method, path, tok string, body io.Reader) *http.Request {
		req, reqErr := http.NewRequestWithContext(ctx, method, baseURL+path, body)
		check(t, reqErr)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req
	}

	for _, tc := range []struct {
		method, path string
	}{
		{http.MethodGet, operation},
		{http.MethodPost, reservations},
		{http.MethodGet, reservations + "/" + uuid.NewString()},
		{http.MethodDelete, reservations},
		{http.MethodGet, "/v1/unknown"},
	} {
		doProblem(newReq(tc.method, tc.path, "", http.NoBody), http.StatusUnauthorized, "unauthorized", "")
	}

	wrongAud := p.Access(t, "employee", "dev", "invitations-api")
	doProblem(newReq(http.MethodGet, operation, wrongAud, http.NoBody), http.StatusUnauthorized, "unauthorized", "")

	noWrite := newReq(http.MethodPost, reservations, readTok("employee"), strings.NewReader(`{"room":"R1"}`))
	noWrite.Header.Set("Content-Type", "application/json")
	noWrite.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(noWrite, http.StatusForbidden, "forbidden", "")

	inactiveWrite := newReq(http.MethodPost, reservations, writeTok("inactive"), strings.NewReader(`{"room":"R1"}`))
	inactiveWrite.Header.Set("Content-Type", "application/json")
	inactiveWrite.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(inactiveWrite, http.StatusForbidden, "forbidden", "")

	deniedRoom := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R3"}`))
	deniedRoom.Header.Set("Content-Type", "application/json")
	deniedRoom.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(deniedRoom, http.StatusForbidden, "forbidden", "")
	if countRows() != 0 {
		t.Fatalf("denied requests created %d reservations", countRows())
	}

	createKey := uuid.NewString()
	queryPost := newReq(http.MethodPost, reservations+"?room=R2", writeTok("employee"), strings.NewReader(`{"room":"R1"}`))
	queryPost.Header.Set("Content-Type", "application/json")
	queryPost.Header.Set("Idempotency-Key", `"`+createKey+`"`)
	doProblem(queryPost, http.StatusBadRequest, "invalid_request", "")
	if rows := countRows(); rows != 0 || p.TokenExchanges() != 0 {
		t.Fatalf("POST with query created %d reservations and exchanged %d tokens", rows, p.TokenExchanges())
	}

	createReq := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R1"}`))
	createReq.Header.Set("Content-Type", "application/json")
	createReq.Header.Set("Idempotency-Key", `"`+createKey+`"`)
	createResp, err := client.Do(createReq)
	check(t, err)
	createBody, err := io.ReadAll(createResp.Body)
	_ = createResp.Body.Close()
	check(t, err)
	var created struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(createBody, &created, json.RejectUnknownMembers(true)))
	location := reservations + "/" + created.ID
	if createResp.StatusCode != http.StatusCreated ||
		createResp.Header.Get("Location") != location ||
		createResp.Header.Get("Cache-Control") != "no-store" ||
		createResp.Header.Get("Traceparent") == "" ||
		created.ID == "" {
		t.Fatalf("create = %d headers=%v body=%q", createResp.StatusCode, createResp.Header, createBody)
	}

	for _, reader := range []string{"employee", "manager"} {
		resp, reqErr := client.Do(newReq(http.MethodGet, location, readTok(reader), http.NoBody))
		check(t, reqErr)
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		check(t, readErr)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		check(t, json.Unmarshal(body, &got, json.RejectUnknownMembers(true)))
		if resp.StatusCode != http.StatusOK || got.ID != created.ID || got.Room != "R1" {
			t.Fatalf("read by %s = %d %q", reader, resp.StatusCode, body)
		}
	}

	doProblem(newReq(http.MethodGet, location, readTok("visitor"), http.NoBody), http.StatusNotFound, "not_found", "")
	doProblem(newReq(http.MethodDelete, reservations, readTok("employee"), http.NoBody), http.StatusMethodNotAllowed, "method_not_allowed", http.MethodPost)
	doProblem(newReq(http.MethodPost, operation, readTok("employee"), http.NoBody), http.StatusMethodNotAllowed, "method_not_allowed", http.MethodGet)
	doProblem(newReq(http.MethodGet, "/v1/does-not-exist", readTok("employee"), http.NoBody), http.StatusNotFound, "not_found", "")

	for _, spoof := range []string{
		`{"room":"R2","customer_id":"00000000-0000-4000-8000-000000000001"}`,
		`{"room":"R2","office":"east"}`,
		`{"room":"R2","issuer":"https://evil.test","subject":"manager"}`,
		`{"room":"R2","id":"00000000-0000-4000-8000-000000000002"}`,
		`{"room":""}`,
		`{`,
		`{"room":"R2"}{}`,
	} {
		req := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(spoof))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
		doProblem(req, http.StatusBadRequest, "invalid_request", "")
	}

	noKeyPost := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R2"}`))
	noKeyPost.Header.Set("Content-Type", "application/json")
	doProblem(noKeyPost, http.StatusBadRequest, "invalid_request", "")

	badType := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R2"}`))
	badType.Header.Set("Content-Type", "text/plain")
	badType.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(badType, http.StatusUnsupportedMediaType, "unsupported_media_type", "")

	badEncoding := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R2"}`))
	badEncoding.Header.Set("Content-Type", "application/json")
	badEncoding.Header.Set("Content-Encoding", "gzip")
	badEncoding.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(badEncoding, http.StatusUnsupportedMediaType, "unsupported_media_type", "")

	oversized := `{"room":"` + strings.Repeat("R", maxBytes) + `"}`
	tooLargeKnown := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(oversized))
	tooLargeKnown.Header.Set("Content-Type", "application/json")
	tooLargeKnown.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(tooLargeKnown, http.StatusRequestEntityTooLarge, "too_large", "")

	tooLargeStream := newReq(http.MethodPost, reservations, writeTok("employee"), struct{ io.Reader }{bytes.NewBufferString(oversized)})
	tooLargeStream.ContentLength = -1
	tooLargeStream.Header.Set("Content-Type", "application/json")
	tooLargeStream.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(tooLargeStream, http.StatusRequestEntityTooLarge, "too_large", "")

	getWithBody := newReq(http.MethodGet, location, readTok("employee"), strings.NewReader(`{"id":"`+created.ID+`"}`))
	getWithBody.Header.Set("Content-Type", "application/json")
	doProblem(getWithBody, http.StatusBadRequest, "invalid_request", "")

	doProblem(newReq(http.MethodGet, operation+"?office=east", readTok("employee"), http.NoBody), http.StatusBadRequest, "invalid_request", "")

	countWithKey := newReq(http.MethodGet, operation, readTok("employee"), http.NoBody)
	countWithKey.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
	doProblem(countWithKey, http.StatusBadRequest, "invalid_request", "")

	if countRows() != 1 {
		t.Fatalf("malformed/spoofed requests mutated reservations: got %d rows, want 1", countRows())
	}

	_, err = admin.Exec(ctx, `UPDATE app.office_staff SET rooms = '{}'
		WHERE customer_id = (SELECT account_id FROM app.customers WHERE subject = 'employee')`)
	check(t, err)
	doProblem(newReq(http.MethodGet, location, readTok("employee"), http.NoBody), http.StatusNotFound, "not_found", "")
	replayRevoked := newReq(http.MethodPost, reservations, writeTok("employee"), strings.NewReader(`{"room":"R1"}`))
	replayRevoked.Header.Set("Content-Type", "application/json")
	replayRevoked.Header.Set("Idempotency-Key", `"`+createKey+`"`)
	doProblem(replayRevoked, http.StatusForbidden, "forbidden", "")

	if countRows() != 1 {
		t.Fatalf("expected exactly 1 reservation at end, got %d", countRows())
	}
}
