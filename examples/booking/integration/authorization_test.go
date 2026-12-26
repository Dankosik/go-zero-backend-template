//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/api"
	bookingsvc "example.com/backend/examples/booking/internal/svc"
	bookingschema "example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	reservations = "/v1/reservations"
	requestKey   = "30000000-0000-4000-8000-000000000001"
)

type office struct {
	owner    *pgxpool.Pool
	provider *identitytest.Provider
	serve    http.HandlerFunc
	role     string
}

func newProtectedAPI(t *testing.T, pool *pgxpool.Pool, trust *identity.Trust, delivery *booking.Delivery) (*web.Server, error) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	check(t, mtls.Write(dir))
	config := bearerapi.Config{
		ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
		TLS: web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
	}
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "booking-web", Audience: "booking-api"}, bookingsvc.ScopeRead)
	check(t, err)
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		checks, err := booking.Mount(delivery)(mux, pool, config, extra)
		if err != nil {
			return err
		}
		if err := checks.Schema(ctx); err != nil {
			return err
		}
		return extra.Require(checks.Access)
	})
	t.Cleanup(resources.Close)
	if err != nil {
		return nil, err
	}
	if err := resources.CheckAccess(ctx); err != nil {
		return nil, err
	}
	return web.NewWithAuth(ctx, config.Server, mux, auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(config.TLS), web.WithReady(func(ctx context.Context) bool { return resources.CheckAccess(ctx) == nil }))
}

func newOffice(t *testing.T, dsn string) office {
	t.Helper()
	ctx := t.Context()
	owner := identitytest.Pool(t, dsn)
	identitytest.Apply(t, owner, "examples/booking/schema/migrations/00001_booking.sql")
	p, trust := issuer(t)
	_, err := owner.Exec(ctx, `WITH people AS (
		INSERT INTO customers (issuer, subject)
		SELECT $1, name FROM unnest('{employee,manager,visitor,inactive}'::text[]) name
		RETURNING account_id, subject
	) INSERT INTO office_staff (customer_id, office, rooms, manages)
		SELECT account_id, office, rooms, manages FROM people JOIN (VALUES
			('employee', 'west', '{R1,R2}'::text[], '{}'::text[]),
			('manager', 'west', '{R2}', '{R1}'),
			('visitor', 'east', '{R3}', '{R1}')
		) grants(subject, office, rooms, manages) USING (subject)`, p.Issuer)
	check(t, err)
	cfg := owner.Config()
	schema := cfg.ConnConfig.RuntimeParams["search_path"]
	role := "booking_" + schema
	_, err = owner.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT ON customers, office_staff, reservations TO "+role+
		"; GRANT UPDATE(lock_anchor) ON office_staff TO "+role+
		"; GRANT INSERT ON reservations TO "+role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, err := owner.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		check(t, err)
	})
	cfg.ConnConfig.RuntimeParams["role"] = role
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	apiPool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(apiPool.Close)
	_, err = apiPool.Exec(ctx, "UPDATE office_staff SET rooms = '{R1,R2,R3}'")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatal("expected the API role to lack permission to change room access")
	}
	api, err := newProtectedAPI(t, apiPool, trust, nil)
	check(t, err)
	return office{owner, p, api.ServeHTTP, role}
}

func (o office) post(t *testing.T, user, room, key string) (*http.Request, *strings.Reader) {
	t.Helper()
	body := strings.NewReader(`{"room":"` + room + `"}`)
	r := httptest.NewRequestWithContext(t.Context(), "POST", reservations, body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"`+key+`"`)
	r.Header.Set("Authorization", "Bearer "+o.provider.SignAccess(t, map[string]any{
		"sub": user, "scope": "booking.read booking.write",
	}))
	return r, body
}

func (o office) book(t *testing.T, user, room, key string, status int) *httptest.ResponseRecorder {
	t.Helper()
	r, body := o.post(t, user, room, key)
	w := expect(t, o.serve, r, status)
	if body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("expected a decoded request and a private response")
	}
	return w
}

func (o office) read(t *testing.T, user, path string, status int) *httptest.ResponseRecorder {
	t.Helper()
	r := get(t, path, nil)
	r.Header.Set("Authorization", "Bearer "+o.provider.Access(t, user, "device", "booking-api"))
	w := expect(t, o.serve, r, status)
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("expected a private read")
	}
	if status == 200 && path != operation {
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		check(t, json.Unmarshal(w.Body.Bytes(), &got))
		if got.Room != "R1" || path != reservations+"/"+got.ID {
			t.Fatal("wrong reservation in response")
		}
	}
	return w
}

func refusal(t *testing.T, w *httptest.ResponseRecorder, location string) {
	t.Helper()
	code := map[int]string{403: "forbidden", 404: "not_found", 409: "conflict", 422: "idempotency_payload_mismatch"}[w.Code]
	title := http.StatusText(w.Code)
	if w.Code == 422 {
		title = "The operation key is bound to another request"
	}
	var got api.Problem
	if code == "" || json.Unmarshal(w.Body.Bytes(), &got, json.RejectUnknownMembers(true)) != nil ||
		int(got.Status) != w.Code || got.Code != code || !api.KnownProblemCode(got.Code).Valid() || got.Title != title ||
		w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("Location") != "" ||
		w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("expected only the public problem")
	}
	headers := fmt.Sprint(w.Header())
	for _, private := range []string{requestKey, "R1", strings.TrimPrefix(location, reservations+"/")} {
		if private != "" && strings.Contains(headers, private) {
			t.Fatal("reservation data in response headers")
		}
	}
}

func (o office) reserve(t *testing.T) string {
	t.Helper()
	return createdLocation(t, o.book(t, "employee", "R1", requestKey, 201))
}

func createdLocation(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var result struct {
		ID uuid.UUID `json:"id"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &result))
	if result.ID == uuid.Nil() || w.Header().Get("Location") != reservations+"/"+result.ID.String() {
		t.Fatal("missing reservation identity")
	}
	return w.Header().Get("Location")
}

func (o office) oneReservation(t *testing.T, location string) {
	t.Helper()
	var ok bool
	check(t, o.owner.QueryRow(t.Context(), `SELECT count(*) = 1 AND bool_and(
		reservation_id = $1 AND subject = 'employee' AND office = 'west' AND room = 'R1' AND request_key = $2)
		FROM reservations JOIN customers ON customer_id = account_id`,
		strings.TrimPrefix(location, reservations+"/"), requestKey).Scan(&ok))
	if !ok {
		t.Fatal("expected only the original reservation and key")
	}
}

func TestBookingAuthorization(t *testing.T) {
	dsn := setupDatabase(t)
	t.Run("RoomLists", func(t *testing.T) {
		o := newOffice(t, dsn)
		location := o.reserve(t)
		for _, column := range []string{"rooms", "manages"} {
			_, err := o.owner.Exec(t.Context(), "UPDATE office_staff SET "+column+" = ARRAY['R1', NULL]")
			if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
				t.Errorf("expected a check violation for a NULL in %s, got %v", column, err)
			}
		}
		_, err := o.owner.Exec(t.Context(), "UPDATE office_staff SET rooms = '{}', manages = '{}'")
		check(t, err)
		refusal(t, o.book(t, "employee", "R1", requestKey, 403), location)
		refusal(t, o.read(t, "manager", location, 404), location)
		o.oneReservation(t, location)
	})
	t.Run("Employee", func(t *testing.T) {
		o := newOffice(t, dsn)
		for _, token := range []string{
			o.provider.Access(t, "employee", "device", "booking-api"),
			o.provider.SignAccess(t, map[string]any{"sub": "inactive", "scope": "booking.read booking.write"}),
		} {
			body := strings.NewReader("{")
			r := httptest.NewRequestWithContext(t.Context(), "POST", reservations, body)
			r.Header.Set("Authorization", "Bearer "+token)
			w := expect(t, o.serve, r, 403)
			refusal(t, w, "")
			if body.Len() != 1 || w.Header().Get("Connection") != "close" {
				t.Fatal("expected refusal before reading the announced body")
			}
		}
		location := o.reserve(t)
		refusal(t, o.book(t, "visitor", "R1", requestKey, 403), location)
		refusal(t, o.read(t, "visitor", location, 404), location)
		refusal(t, o.book(t, "employee", "R1", uuid.New().String(), 409), location)
		o.oneReservation(t, location)
	})
	t.Run("Scope", func(t *testing.T) {
		o := newOffice(t, dsn)
		_, err := o.owner.Exec(t.Context(), "UPDATE office_staff SET rooms = '{R1}' WHERE office = 'east'")
		check(t, err)
		first := o.reserve(t)
		second := createdLocation(t, o.book(t, "manager", "R2", requestKey, 201))
		refusal(t, o.book(t, "employee", "R2", uuid.New().String(), 409), second)
		third := createdLocation(t, o.book(t, "visitor", "R1", requestKey, 201))
		var ok bool
		check(t, o.owner.QueryRow(t.Context(), `SELECT count(*) = 3 AND bool_and(
			request_key = $1 AND (subject, office, room, '/v1/reservations/' || reservation_id) IN (
				('employee', 'west', 'R1', $2), ('manager', 'west', 'R2', $3), ('visitor', 'east', 'R1', $4)))
			FROM reservations JOIN customers ON customer_id = account_id`,
			requestKey, first, second, third).Scan(&ok))
		if !ok {
			t.Fatal("expected separate reservations for each employee and office")
		}
	})
	t.Run("Manager", func(t *testing.T) {
		o := newOffice(t, dsn)
		location := o.reserve(t)
		o.read(t, "manager", location, 200)
		if w := o.read(t, "manager", operation, 200); w.Body.String() != `{"count":0}` {
			t.Fatal("managing a room added another employee's reservation to the count")
		}
		_, err := o.owner.Exec(t.Context(), `UPDATE office_staff SET manages = '{}', rooms = '{R1,R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'manager')`)
		check(t, err)
		refusal(t, o.read(t, "manager", location, 404), location)
		o.read(t, "employee", location, 200)
		o.oneReservation(t, location)
	})
	t.Run("Replay", func(t *testing.T) {
		o := newOffice(t, dsn)
		location := o.reserve(t)
		refusal(t, o.book(t, "employee", "R3", requestKey, 403), location)
		const change = `UPDATE office_staff SET rooms = $1
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`
		_, err := o.owner.Exec(t.Context(), change, []string{"R2"})
		check(t, err)
		refusal(t, o.book(t, "employee", "R1", requestKey, 403), location)
		refusal(t, o.book(t, "employee", "R2", requestKey, 403), location)
		refusal(t, o.read(t, "employee", location, 404), location)
		if w := o.read(t, "employee", operation, 200); w.Body.String() != `{"count":0}` {
			t.Fatal("revoked room was still counted")
		}
		o.oneReservation(t, location)
		_, err = o.owner.Exec(t.Context(), change, []string{"R1", "R2"})
		check(t, err)
		_, err = o.owner.Exec(t.Context(), "REVOKE INSERT ON reservations FROM "+o.role)
		check(t, err)
		o.provider.Advance(6 * time.Minute)
		refusal(t, o.book(t, "employee", "R2", requestKey, 422), location)
		if o.reserve(t) != location {
			t.Fatal("replay did not restore the original reservation")
		}
		o.oneReservation(t, location)
	})
}

func TestBookingContention(t *testing.T) {
	dsn := setupDatabase(t)
	t.Run("SameRoom", func(t *testing.T) {
		o := newOffice(t, dsn)
		first, _ := o.post(t, "employee", "R2", requestKey)
		second, _ := o.post(t, "manager", "R2", requestKey)
		winner, loser := concurrentInserts(t, o.serve, o.owner, "reservations", first, second)
		if winner.Code == http.StatusConflict {
			winner, loser = loser, winner
		}
		if winner.Code != http.StatusCreated || loser.Code != http.StatusConflict {
			t.Fatalf("competing reservations returned %d and %d", winner.Code, loser.Code)
		}
		location := createdLocation(t, winner)
		refusal(t, loser, location)
		var ok bool
		check(t, o.owner.QueryRow(t.Context(), `SELECT count(*) = 1 AND bool_and(
			office = 'west' AND room = 'R2' AND '/v1/reservations/' || reservation_id = $1)
			FROM reservations`, location).Scan(&ok))
		if !ok {
			t.Fatal("only the winning reservation must persist")
		}
	})
	for _, tc := range []struct {
		name, room string
		status     int
	}{
		{"Replay", "R1", 201},
		{"Mismatch", "R2", 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := newOffice(t, dsn)
			ctx := t.Context()
			tx, err := o.owner.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			var id string
			check(t, tx.QueryRow(ctx, `WITH employee AS (
				SELECT customer_id, office FROM office_staff JOIN customers ON customer_id = account_id
				WHERE subject = 'employee' FOR UPDATE OF office_staff
			) INSERT INTO reservations (customer_id, office, room, request_key)
				SELECT customer_id, office, 'R1', $1 FROM employee RETURNING reservation_id`, requestKey).Scan(&id))
			location := reservations + "/" + id
			w := o.waitingPost(t, tx, tc.room, tc.status, func() { check(t, tx.Commit(ctx)) })
			if tc.status == 201 {
				if createdLocation(t, w) != location {
					t.Fatal("waiting request did not recover the winning reservation")
				}
			} else {
				refusal(t, w, location)
			}
			o.oneReservation(t, location)
		})
	}
	t.Run("Revocation", func(t *testing.T) {
		o := newOffice(t, dsn)
		ctx := t.Context()
		tx, err := o.owner.Begin(ctx)
		check(t, err)
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		_, err = tx.Exec(ctx, `UPDATE office_staff SET rooms = '{}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
		check(t, err)
		w := o.waitingPost(t, tx, "R1", 403, func() { check(t, tx.Commit(ctx)) })
		refusal(t, w, "")
		o.noReservations(t)
	})
	for _, tc := range []struct {
		name         string
		duringCommit bool
		code         string
	}{
		{"Cancellation", false, "internal"},
		{"CommitCancellation", true, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := newOffice(t, dsn)
			ctx := t.Context()
			lock := `SELECT FROM office_staff
				WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee') FOR SHARE`
			if tc.duringCommit {
				_, err := o.owner.Exec(ctx, `ALTER TABLE reservations ALTER CONSTRAINT
					reservations_customer_id_fkey DEFERRABLE INITIALLY DEFERRED`)
				check(t, err)
				lock = "SELECT FROM customers WHERE subject = 'employee' FOR UPDATE"
			}
			tx, err := o.owner.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			_, err = tx.Exec(ctx, lock)
			check(t, err)
			w := o.waitingPost(t, tx, "R1", 500, nil)
			var problem api.Problem
			check(t, json.Unmarshal(w.Body.Bytes(), &problem, json.RejectUnknownMembers(true)))
			if int(problem.Status) != w.Code || problem.Code != tc.code || !api.KnownProblemCode(problem.Code).Valid() || w.Header().Get("Location") != "" {
				t.Fatalf("canceled POST gave %q, want %q without Location", problem.Code, tc.code)
			}
			check(t, tx.Commit(ctx))
			if !tc.duringCommit {
				o.noReservations(t)
			}
			o.oneReservation(t, o.reserve(t))
		})
	}
	t.Run("BusyPool", func(t *testing.T) {
		o := newOffice(t, dsn)
		ctx := t.Context()
		var custID uuid.UUID
		check(t, o.owner.QueryRow(ctx, `SELECT account_id FROM customers WHERE subject = 'employee'`).Scan(&custID))
		cfg := o.owner.Config()
		cfg.ConnConfig.RuntimeParams["role"] = o.role
		cfg.MaxConns = 1
		oneSlot, err := pgxpool.NewWithConfig(ctx, cfg)
		check(t, err)
		t.Cleanup(oneSlot.Close)

		service := bookingsvc.Reservations{Pool: oneSlot}
		member := bookingsvc.Staff{ID: custID, Office: "west"}
		held, err := oneSlot.Acquire(ctx)
		check(t, err)
		releaseHeld := sync.OnceFunc(held.Release)
		defer releaseHeld()
		callCtx, stop := context.WithTimeout(ctx, 1100*time.Millisecond)
		start := time.Now()
		_, busyErr := service.Reserve(callCtx, member, uuid.New().String(), "R1")
		elapsed := time.Since(start)
		stop()
		if !errors.Is(busyErr, postgres.ErrAcquireTimeout) || errors.Is(busyErr, context.DeadlineExceeded) || elapsed >= 500*time.Millisecond {
			t.Fatalf("busy pool Reserve returned %v in %v, want ErrAcquireTimeout under 500ms", busyErr, elapsed)
		}
		shortCtx, stopShort := context.WithTimeout(ctx, 625*time.Millisecond)
		_, parentErr := service.Reserve(shortCtx, member, uuid.New().String(), "R1")
		stopShort()
		if !errors.Is(parentErr, context.DeadlineExceeded) || errors.Is(parentErr, postgres.ErrAcquireTimeout) {
			t.Fatalf("work deadline Reserve returned %v, want context.DeadlineExceeded", parentErr)
		}
		cancelCtx, stopCancel := context.WithCancel(ctx)
		timer := time.AfterFunc(15*time.Millisecond, stopCancel)
		defer timer.Stop()
		_, cancelErr := service.Reserve(cancelCtx, member, uuid.New().String(), "R1")
		stopCancel()
		if !errors.Is(cancelErr, context.Canceled) {
			t.Fatalf("canceled Reserve returned %v, want context.Canceled", cancelErr)
		}
		readStart := time.Now()
		_, readErr := bookingsvc.OfficeStaff(ctx, oneSlot, custID)
		readElapsed := time.Since(readStart)
		releaseHeld()
		if !errors.Is(readErr, postgres.ErrAcquireTimeout) || readElapsed >= 500*time.Millisecond {
			t.Fatalf("busy pool OfficeStaff returned %v in %v, want ErrAcquireTimeout under 500ms", readErr, readElapsed)
		}
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("busy pool Reserve leaked %d connections", oneSlot.Stat().AcquiredConns())
		}
		id, err := service.Reserve(ctx, member, requestKey, "R1")
		if err != nil || id == "" {
			t.Fatalf("follow-up Reserve failed: (%q, %v)", id, err)
		}
		gotRoom, err := bookingsvc.GetReservation(ctx, oneSlot, member, uuid.MustParse(id))
		if err != nil || gotRoom != "R1" || oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("follow-up GetReservation = (%q, %v) acquired=%d", gotRoom, err, oneSlot.Stat().AcquiredConns())
		}
		o.oneReservation(t, reservations+"/"+id)
	})
	t.Run("QueryTimeout", func(t *testing.T) {
		o := newOffice(t, dsn)
		ctx := t.Context()
		_, err := o.owner.Exec(ctx, `CREATE FUNCTION fail_http_57014() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
		END $$;
		CREATE TRIGGER trg_fail_http_57014 BEFORE INSERT ON reservations
		FOR EACH ROW EXECUTE FUNCTION fail_http_57014()`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = o.owner.Exec(cleanCtx, `DROP TRIGGER IF EXISTS trg_fail_http_57014 ON reservations; DROP FUNCTION IF EXISTS fail_http_57014()`)
		})
		r, _ := o.post(t, "employee", "R1", requestKey)
		assertProblem(t, serveRec(o.serve, r), http.StatusGatewayTimeout, "timeout", "")
		_, err = o.owner.Exec(ctx, `DROP TRIGGER trg_fail_http_57014 ON reservations; DROP FUNCTION fail_http_57014()`)
		check(t, err)
		o.noReservations(t)
	})
}

func (o office) noReservations(t *testing.T) {
	t.Helper()
	var count int
	check(t, o.owner.QueryRow(t.Context(), "SELECT count(*) FROM reservations").Scan(&count))
	if count != 0 {
		t.Fatalf("found %d reservations, want none", count)
	}
}

func (o office) waitingPost(t *testing.T, holder pgx.Tx, room string, status int, release func()) *httptest.ResponseRecorder {
	t.Helper()
	r, _ := o.post(t, "employee", room, requestKey)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.serve(w, r.WithContext(ctx))
	}()
	defer func() {
		cancel()
		<-done
	}()
	pending := errors.New("waiting for lock")
	earlyReturn := errors.New("post returned before waiting")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		var waiting bool
		if err := holder.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks
			WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if waiting {
			return struct{}{}, nil
		}
		select {
		case <-done:
			return struct{}{}, backoff.Permanent(earlyReturn)
		default:
			return struct{}{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		if errors.Is(err, earlyReturn) {
			t.Fatalf("POST returned %d without waiting for the lock", w.Code)
		}
		t.Fatal(err)
	}
	if release == nil {
		cancel()
	} else {
		release()
	}
	<-done
	if w.Code != status {
		t.Fatalf("waiting POST returned %d, want %d", w.Code, status)
	}
	return w
}

func TestBookingProtectedBoundary(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner:  "booking",
		Roles:  []string{"app"},
		Base:   bookingschema.Migrations(),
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
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = admin.Close(cleanCtx)
	})
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	t.Cleanup(appPool.Close)

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH people AS (
		INSERT INTO app.customers (issuer, subject)
		SELECT $1, name FROM unnest('{employee,manager,visitor}'::text[]) name
		RETURNING account_id, subject
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, office, rooms, manages FROM people JOIN (VALUES
			('employee', 'west', '{R1,R2}'::text[], '{}'::text[]),
			('manager', 'west', '{R2}', '{R1}'),
			('visitor', 'east', '{R3}', '{R1}')
		) grants(subject, office, rooms, manages) USING (subject)`, p.Issuer)
	check(t, err)

	openAPI := func() (*web.Server, error) { return newProtectedAPI(t, appPool, trust, nil) }

	_, err = admin.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON app.office_staff FROM booking_app")
	check(t, err)
	restoreLockAnchor := sync.OnceFunc(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "GRANT UPDATE (lock_anchor) ON app.office_staff TO booking_app")
	})
	t.Cleanup(restoreLockAnchor)
	if _, err := openAPI(); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup without lock_anchor grant = %v, want postgres.ErrTarget", err)
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE (lock_anchor) ON app.office_staff TO booking_app")
	check(t, err)

	api, err := openAPI()
	check(t, err)

	expect(t, api.ServeHTTP, get(t, "/livez", nil), http.StatusOK)
	expect(t, api.ServeHTTP, get(t, "/readyz", nil), http.StatusOK)
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.reservations FROM booking_app")
	check(t, err)
	expect(t, api.ServeHTTP, get(t, "/readyz", nil), http.StatusServiceUnavailable)
	if _, err := openAPI(); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup without reservation INSERT = %v, want postgres.ErrTarget", err)
	}
	_, err = admin.Exec(ctx, "GRANT INSERT ON app.reservations TO booking_app")
	check(t, err)
	expect(t, api.ServeHTTP, get(t, "/readyz", nil), http.StatusOK)

	for _, r := range []*http.Request{
		httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/unknown", http.NoBody),
		httptest.NewRequestWithContext(ctx, http.MethodDelete, reservations, http.NoBody),
	} {
		w := serveRec(api.ServeHTTP, r)
		assertProblem(t, w, http.StatusUnauthorized, "unauthorized", "")
		if w.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("%s %s missing Bearer challenge: %v", r.Method, r.URL.Path, w.Header())
		}
	}

	readTok := func(sub string) string { return p.Access(t, sub, "dev", "booking-api") }
	writeTok := p.SignAccess(t, map[string]any{"sub": "employee", "scope": "booking.read booking.write"})
	postReq := func(path, body string) *http.Request {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+writeTok)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		return r
	}
	authGet := func(sub, path string) *http.Request {
		r := httptest.NewRequestWithContext(ctx, http.MethodGet, path, http.NoBody)
		r.Header.Set("Authorization", "Bearer "+readTok(sub))
		return r
	}

	for _, token := range []string{
		readTok("employee"),
		p.SignAccess(t, map[string]any{"sub": "stranger", "scope": "booking.read booking.write"}),
	} {
		body := strings.NewReader("{")
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations+"?room=R2", body)
		r.Header.Set("Authorization", "Bearer "+token)
		assertProblem(t, serveRec(api.ServeHTTP, r), http.StatusForbidden, "forbidden", "")
		if body.Len() != 1 {
			t.Fatal("unauthorized reservation body was read")
		}
	}
	assertProblem(t, serveRec(api.ServeHTTP, postReq(reservations+"?room=R2", `{"room":"R1"}`)), http.StatusBadRequest, "invalid_request", "")
	duplicate := postReq(reservations, `{"room":"R1"}`)
	duplicate.Header.Add("Idempotency-Key", `"`+requestKey+`"`)
	assertProblem(t, serveRec(api.ServeHTTP, duplicate), http.StatusBadRequest, "invalid_request", "")
	w := expect(t, api.ServeHTTP, postReq(reservations, `{"room":"R1"}`), http.StatusCreated)
	location := createdLocation(t, w)
	for _, reader := range []string{"employee", "manager"} {
		rec := expect(t, api.ServeHTTP, authGet(reader, location), http.StatusOK)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		check(t, json.Unmarshal(rec.Body.Bytes(), &got))
		if reservations+"/"+got.ID != location || got.Room != "R1" {
			t.Fatalf("read by %s got %+v, want %s R1", reader, got, location)
		}
	}
	assertProblem(t, serveRec(api.ServeHTTP, authGet("visitor", location)), http.StatusNotFound, "not_found", "")
	assertProblem(t, serveRec(api.ServeHTTP, authGet("employee", "/v1/does-not-exist")), http.StatusNotFound, "not_found", "")

	delRes := httptest.NewRequestWithContext(ctx, http.MethodDelete, reservations, http.NoBody)
	delRes.Header.Set("Authorization", "Bearer "+readTok("employee"))
	assertProblem(t, serveRec(api.ServeHTTP, delRes), http.StatusMethodNotAllowed, "method_not_allowed", http.MethodPost)

	postCount := httptest.NewRequestWithContext(ctx, http.MethodPost, operation, http.NoBody)
	postCount.Header.Set("Authorization", "Bearer "+readTok("employee"))
	assertProblem(t, serveRec(api.ServeHTTP, postCount), http.StatusMethodNotAllowed, "method_not_allowed", "GET, HEAD")

	for _, badBody := range []string{
		`{"room":"R2","customer_id":"00000000-0000-4000-8000-000000000001"}`,
		`{"room":"R2","office":"east"}`,
		`{"room":""}`,
	} {
		assertProblem(t, serveRec(api.ServeHTTP, postReq(reservations, badBody)), http.StatusBadRequest, "invalid_request", "")
	}
	getWithBody := httptest.NewRequestWithContext(ctx, http.MethodGet, location, strings.NewReader(`{"id":"1"}`))
	getWithBody.Header.Set("Authorization", "Bearer "+readTok("employee"))
	getWithBody.Header.Set("Content-Type", "application/json")
	assertProblem(t, serveRec(api.ServeHTTP, getWithBody), http.StatusBadRequest, "invalid_request", "")
	assertProblem(t, serveRec(api.ServeHTTP, authGet("employee", reservations+"/not-a-uuid")), http.StatusBadRequest, "invalid_request", "")
	assertProblem(t, serveRec(api.ServeHTTP, authGet("employee", location+"?office=east")), http.StatusBadRequest, "invalid_request", "")
	getWithKey := authGet("employee", location)
	getWithKey.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	assertProblem(t, serveRec(api.ServeHTTP, getWithKey), http.StatusBadRequest, "invalid_request", "")
	assertProblem(t, serveRec(api.ServeHTTP, authGet("employee", operation+"?office=east")), http.StatusBadRequest, "invalid_request", "")
	countWithKey := authGet("employee", operation)
	countWithKey.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	assertProblem(t, serveRec(api.ServeHTTP, countWithKey), http.StatusBadRequest, "invalid_request", "")

	_, err = appPool.Exec(ctx, "INSERT INTO app.customers (issuer, subject) VALUES ($1, 'self-registered')", p.Issuer)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("booking_app INSERT into customers = %v, want InsufficientPrivilege", err)
	}
	_, err = appPool.Exec(ctx, "UPDATE app.office_staff SET rooms = '{R1,R2,R3}'")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("booking_app UPDATE office_staff.rooms = %v, want InsufficientPrivilege", err)
	}
	strangerPost := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, strings.NewReader(`{"room":"R1"}`))
	strangerPost.Header.Set("Authorization", "Bearer "+p.SignAccess(t, map[string]any{"sub": "stranger", "scope": "booking.read booking.write"}))
	strangerPost.Header.Set("Content-Type", "application/json")
	strangerPost.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	assertProblem(t, serveRec(api.ServeHTTP, strangerPost), http.StatusForbidden, "forbidden", "")
	assertProblem(t, serveRec(api.ServeHTTP, authGet("stranger", operation)), http.StatusForbidden, "forbidden", "")
	var strangerRows int
	check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.customers WHERE subject = 'stranger'").Scan(&strangerRows))
	if strangerRows != 0 {
		t.Fatalf("unregistered caller created %d customer rows", strangerRows)
	}

	var rows int
	check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.reservations").Scan(&rows))
	if rows != 1 {
		t.Fatalf("got %d reservations, want 1", rows)
	}
	_, err = admin.Exec(ctx, "ALTER TABLE app.reservations DROP CONSTRAINT reservations_office_room_key")
	check(t, err)
	if _, err := openAPI(); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup without room uniqueness = %v, want postgres.ErrTarget", err)
	}
}
