package svc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
)

type stubRow struct {
	scanFn func(dest ...any) error
}

func (r stubRow) Scan(dest ...any) error { return r.scanFn(dest...) }

type stubQuerier struct {
	calls int
	row   pgx.Row
}

func (q *stubQuerier) QueryRow(context.Context, string, ...any) pgx.Row {
	q.calls++
	return q.row
}

func scanInvitationRow(invID, email, teamID, actorID string, accessRevoked bool) stubRow {
	return stubRow{scanFn: func(dest ...any) error {
		if len(dest) != 8 {
			return errors.New("unexpected scan column count")
		}
		strings := []string{invID, email, teamID, actorID}
		for i, v := range strings {
			p, ok := dest[i].(*string)
			if !ok {
				return errors.New("unexpected string scan target")
			}
			*p = v
		}
		bools := []bool{accessRevoked, true, true, true}
		for i, v := range bools {
			p, ok := dest[4+i].(*bool)
			if !ok {
				return errors.New("unexpected bool scan target")
			}
			*p = v
		}
		return nil
	}}
}

func TestReplayRejectsCorruptReceipts(t *testing.T) {
	const (
		teamID  = "10000000-0000-4000-8000-000000000001"
		actorID = "20000000-0000-4000-8000-000000000002"
		invID   = "30000000-0000-4000-8000-000000000003"
		email   = "alex@example.test"
	)
	actor := Actor{TenantID: teamID, PrincipalID: actorID}
	authorizedRow := scanInvitationRow(invID, email, teamID, actorID, false)
	revokedRow := scanInvitationRow(invID, email, teamID, actorID, true)

	valid, err := receipt(http.StatusCreated, email, api.Created{ID: invID})
	if err != nil {
		t.Fatal(err)
	}
	okDB := &stubQuerier{row: authorizedRow}
	got, err := replay(t.Context(), okDB, actor, valid, email)
	if err != nil || got.ID != invID || okDB.calls != 1 {
		t.Fatalf("valid receipt replay = (%+v, %v) calls=%d", got, err, okDB.calls)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*idempotency.Receipt)
	}{
		{"wrong_response_version", func(r *idempotency.Receipt) { r.ResponseVersion = 2 }},
		{"wrong_http_status", func(r *idempotency.Receipt) { r.HTTPStatus = http.StatusOK }},
		{"invalid_response_json", func(r *idempotency.Receipt) { r.Response = jsontext.Value(`{`) }},
		{"unknown_response_field", func(r *idempotency.Receipt) { r.Response = jsontext.Value(`{"id":"` + invID + `","extra":1}`) }},
		{"non_uuid_response_id", func(r *idempotency.Receipt) { r.Response = jsontext.Value(`{"id":"not-a-uuid"}`) }},
		{"uppercase_response_id", func(r *idempotency.Receipt) {
			r.Response = jsontext.Value(`{"id":"30000000-0000-4000-8000-00000000000A"}`)
		}},
	} {
		t.Run("corrupt_response/"+tc.name, func(t *testing.T) {
			r := valid
			tc.mutate(&r)
			db := &stubQuerier{row: authorizedRow}
			got, err := replay(t.Context(), db, actor, r, email)
			if !errors.Is(err, idempotency.ErrUnresolved) || got != (api.Created{}) || db.calls != 0 {
				t.Fatalf("%s: got (%+v, %v) dbCalls=%d, want ErrUnresolved before DB lookup", tc.name, got, err, db.calls)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		mutate func(*idempotency.Receipt)
	}{
		{"wrong_comparison_version", func(r *idempotency.Receipt) { r.ComparisonVersion = 2 }},
		{"non_string_intent_number", func(r *idempotency.Receipt) { r.Intent = jsontext.Value(`123`) }},
		{"non_string_intent_object", func(r *idempotency.Receipt) { r.Intent = jsontext.Value(`{"email":"alex@example.test"}`) }},
		{"empty_string_intent", func(r *idempotency.Receipt) { r.Intent = jsontext.Value(`""`) }},
	} {
		t.Run("corrupt_intent/"+tc.name, func(t *testing.T) {
			r := valid
			tc.mutate(&r)
			db := &stubQuerier{row: authorizedRow}
			got, err := replay(t.Context(), db, actor, r, email)
			if !errors.Is(err, idempotency.ErrUnresolved) || got != (api.Created{}) || db.calls != 1 {
				t.Fatalf("%s: got (%+v, %v) dbCalls=%d, want ErrUnresolved after auth check", tc.name, got, err, db.calls)
			}
			revokedDB := &stubQuerier{row: revokedRow}
			if _, err := replay(t.Context(), revokedDB, actor, r, email); !errors.Is(err, ErrReplayDenied) {
				t.Fatalf("%s on revoked invitation = %v, want ErrReplayDenied before intent inspection", tc.name, err)
			}
		})
	}
}
