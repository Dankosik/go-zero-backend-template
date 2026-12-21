package booking_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/tests/adoption/testdata/booking"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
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

func newOffice(t *testing.T) office {
	t.Helper()
	ctx := t.Context()
	owner := identitytest.Pool(t)
	identitytest.Apply(t, owner, "schema.sql")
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
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := owner.Exec(ctx, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		check(t, err)
	})
	cfg.ConnConfig.RuntimeParams["role"] = role
	apiPool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(apiPool.Close)
	_, err = apiPool.Exec(ctx, "UPDATE office_staff SET rooms = '{R1,R2,R3}'")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
		t.Fatal("expected the API role to lack permission to change room access")
	}
	api, err := booking.NewAPI(local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8,
		TimeoutMillis: 2000, MaxBytes: 4096,
	}, identity.Profile{ClientID: "booking-web", Audience: "booking-api"}, "booking.read", trust, apiPool)
	check(t, err)
	server, err := rest.NewServerless(api)
	check(t, err)
	return office{owner, p, server.Serve, role}
}

func (o office) book(t *testing.T, user, room, key string, status int) *httptest.ResponseRecorder {
	t.Helper()
	body := strings.NewReader(`{"room":"` + room + `"}`)
	r := httptest.NewRequestWithContext(t.Context(), "POST", reservations, body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"`+key+`"`)
	r.Header.Set("Authorization", "Bearer "+o.provider.SignAccess(t, map[string]any{
		"sub": user, "scope": "booking.read booking.write",
	}))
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
		var got struct{ ID, Room string }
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
	var got map[string]any
	check(t, json.Unmarshal(w.Body.Bytes(), &got))
	if code == "" || !reflect.DeepEqual(got, map[string]any{"status": float64(w.Code), "code": code, "title": title}) ||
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
	w := o.book(t, "employee", "R1", requestKey, 201)
	var result struct{ ID uuid.UUID }
	check(t, json.Unmarshal(w.Body.Bytes(), &result))
	if result.ID == uuid.Nil || w.Header().Get("Location") != reservations+"/"+result.ID.String() {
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
	t.Run("Employee", func(t *testing.T) {
		o := newOffice(t)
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
		refusal(t, o.book(t, "employee", "R1", uuid.NewString(), 409), location)
		o.oneReservation(t, location)
	})
	t.Run("Manager", func(t *testing.T) {
		o := newOffice(t)
		location := o.reserve(t)
		o.read(t, "manager", location, 200)
		_, err := o.owner.Exec(t.Context(), `UPDATE office_staff SET manages = '{}', rooms = '{R1,R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'manager')`)
		check(t, err)
		refusal(t, o.read(t, "manager", location, 404), location)
		o.read(t, "employee", location, 200)
		o.oneReservation(t, location)
	})
	t.Run("Replay", func(t *testing.T) {
		o := newOffice(t)
		location := o.reserve(t)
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
