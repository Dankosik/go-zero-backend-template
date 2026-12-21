//go:build messaging

package handler_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/adoption/invitations/internal/svc"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
)

const changed = `{"email":"second@example.test"}`

type invitationSite struct {
	*invitationtest.DB
	issuer        *identitytest.Provider
	team, account string
}

func (site *invitationSite) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := site.Admin.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func newSite(t *testing.T) *invitationSite {
	t.Helper()
	site := &invitationSite{
		DB:     invitationtest.Start(t),
		issuer: identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create"),
		team:   uuid.NewString(), account: uuid.NewString(),
	}
	site.exec(t, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", site.issuer.Issuer, site.account)
	site.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
        VALUES ($1,$2,true,true,true)`, site.team, site.account)
	return site
}

type replica struct {
	*httptest.Server
	pool                    *pgxpool.Pool
	reads, attempts, checks atomic.Int32
	checkQuota              func(context.Context) error
	beforeCommit            func()
	afterCommit             func(context.Context)
}

func (site *invitationSite) mount(t *testing.T, pool *pgxpool.Pool, team string) *replica {
	t.Helper()
	trust, err := identity.NewTrust(identity.Config{
		Issuer: site.issuer.Issuer, Roots: site.issuer.Roots, Now: site.issuer.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	api := &replica{pool: pool}
	service, err := svc.NewServiceContext(4096, trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, team, pool, api.create)
	if err != nil {
		t.Fatal(err)
	}
	ready := func(ctx context.Context) bool {
		return trust.Ready(ctx) == nil && svc.CheckMembership(ctx, pool) == nil && svc.CheckInvitations(ctx, pool) == nil && idempotency.CheckReplay(ctx, pool) == nil
	}
	api.Server = mountInvitations(t, service, ready, &api.reads)
	return api
}

func (site *invitationSite) signed(t *testing.T, r *http.Request, subject string) *http.Request {
	t.Helper()
	r.Header.Set("Authorization", "Bearer "+site.issuer.Access(t, subject, "new-session", "team-api"))
	return r
}

func (site *invitationSite) post(t *testing.T, api *replica, body string) *http.Request {
	t.Helper()
	return site.signed(t, post(t, api.Server, body), "admin")
}

func (site *invitationSite) count(t *testing.T, n int) {
	t.Helper()
	var records, receipts, matched int
	err := site.Admin.QueryRow(t.Context(), `SELECT
        (SELECT count(*) FROM app.invitations), (SELECT count(*) FROM app.request_receipt), count(*)
        FROM app.invitations i JOIN app.request_receipt r
        ON i.team_id=r.tenant_id AND i.created_by=r.principal_id AND i.id::text=r.response->>'id'
        AND i.email=r.intent#>>'{}' AND r.operation='invitations.create'`).Scan(&records, &receipts, &matched)
	if err != nil || records != n || receipts != n || matched != n {
		t.Fatalf("got invitations=%d, receipts=%d, matching=%d, want %d each: %v", records, receipts, matched, n, err)
	}
}

func TestProtectedInvitation(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, site.App, site.team)
	logs := logtest.NewCollector(t)
	defer api.Close()
	bad := site.post(t, api, "{")
	bad.Header.Del("Idempotency-Key")
	bad.Header.Add("Authorization", bad.Header.Get("Authorization"))
	send(t, api.Server, bad, 401, "unauthorized")
	for _, subject := range []string{"outsider", "Admin"} {
		send(t, api.Server, site.signed(t, post(t, api.Server, "{"), subject), 403, "forbidden")
	}
	readToken := site.issuer.SignAccess(t, map[string]any{"sub": "admin", "scope": "invitations.get"})
	readOnly := func(r *http.Request) *http.Request {
		r.Header.Set("Authorization", "Bearer "+readToken)
		return r
	}
	send(t, api.Server, readOnly(post(t, api.Server, "{")), 403, "forbidden")
	if api.reads.Load() != 0 || api.attempts.Load() != 0 {
		t.Fatal("read or started creation before action approval")
	}
	send(t, api.Server, site.post(t, api, `{"email":"guest@outside.test"}`), 403, "forbidden")
	if api.reads.Load() == 0 || api.attempts.Load() != 0 {
		t.Fatal("recipient denial must precede receipt and quota")
	}
	site.count(t, 0)
	id := create(t, api.Server, site.post(t, api, payload))
	if api.attempts.Load() != 1 || api.checks.Load() != 1 {
		t.Fatal("expected one creation and quota check")
	}
	site.count(t, 1)
	get := func() *http.Request {
		return request(t, api.Server, "GET", collection+"/"+id, "")
	}
	checkRead := func(r *http.Request) {
		t.Helper()
		res := send(t, api.Server, r, 200, "")
		var current types.Invitation
		if json.Unmarshal(res.body, &current) != nil || current.ID != id || current.Email != email {
			t.Fatal("authorized read lost the invitation")
		}
	}
	checkRead(readOnly(get()))
	site.exec(t, "UPDATE app.team_members SET can_invite=false")
	before := api.reads.Load()
	for _, body := range []string{payload, changed, "{"} {
		send(t, api.Server, site.post(t, api, body), 403, "forbidden").hides(t, id)
	}
	if api.reads.Load() != before || api.attempts.Load() != 1 {
		t.Fatal("revocation did not stop access before reading the body")
	}
	checkRead(site.signed(t, get(), "admin"))
	site.exec(t, "UPDATE app.team_members SET can_invite=true")
	site.exec(t, "UPDATE app.invitations SET access_revoked=true")
	send(t, api.Server, site.signed(t, get(), "admin"), 404, "not_found").hides(t, id)
	for _, body := range []string{payload, changed} {
		send(t, api.Server, site.post(t, api, body), 403, "forbidden").hides(t, id)
	}
	site.exec(t, "UPDATE app.invitations SET access_revoked=false")
	if got := create(t, api.Server, site.post(t, api, payload)); got != id {
		t.Fatal("restored a different result")
	}
	send(t, api.Server, site.post(t, api, changed), 422, "idempotency_payload_mismatch").hides(t, id)
	if api.checks.Load() != 1 {
		t.Fatal("quota called while recovering an existing decision")
	}
	site.exec(t, "REVOKE SELECT (active) ON app.team_members FROM invitations_app")
	send(t, api.Server, site.post(t, api, payload), 503, "dependency_unavailable").hides(t, id)
	site.exec(t, "GRANT SELECT (active) ON app.team_members TO invitations_app")
	site.exec(t, "REVOKE SELECT ON app.invitation_accounts FROM invitations_app")
	send(t, api.Server, site.post(t, api, payload), 503, "dependency_unavailable").hides(t, id)
	send(t, api.Server, readOnly(post(t, api.Server, payload)), 403, "forbidden").hides(t, id)
	api.Close()
	signals := logs.String()
	for _, private := range []string{site.account, site.team, id, email, "second@example.test", "outside.test", strings.Trim(key, `"`), "app.team_members", "app.invitation_accounts", "invitations_app", "Bearer ", "eyJ"} {
		if strings.Contains(signals, private) {
			t.Fatal("private data in access events")
		}
	}
	checkAccessLog(t, signals, []accessOutcome{
		{401, "", ""},
		{403, "user", "action_denied"}, {403, "user", "action_denied"}, {403, "user", "action_denied"},
		{403, "user", "resource_denied"}, {201, "user", "allowed"}, {200, "user", "allowed"},
		{403, "user", "action_denied"}, {403, "user", "action_denied"}, {403, "user", "action_denied"}, {200, "user", "allowed"},
		{404, "user", "resource_denied"}, {403, "user", "replay_denied"}, {403, "user", "replay_denied"},
		{201, "user", "allowed"}, {422, "user", "allowed"}, {503, "user", "source_unavailable"},
		{503, "user", "source_unavailable"}, {403, "user", "action_denied"},
	})
	site.count(t, 1)
}

type accessOutcome struct {
	Status int
	Kind   string `json:"caller_kind"`
	Reason string `json:"access_reason"`
}

func checkAccessLog(t *testing.T, signals string, want []accessOutcome) {
	t.Helper()
	var got []accessOutcome
	for line := range strings.Lines(signals) {
		var event struct {
			Content string
			accessOutcome
		}
		if json.Unmarshal([]byte(line), &event) != nil {
			t.Fatal("invalid log record")
		}
		if event.Content == "http request" {
			got = append(got, event.accessOutcome)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("final decisions = %v, want %v", got, want)
	}
}

func (api *replica) create(ctx context.Context, actor svc.Actor, key, email string) (types.Created, error) {
	api.attempts.Add(1)
	scope := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}
	saved, err := idempotency.Lookup(ctx, api.pool, scope, invitationtest.DeferComparison)
	if err == nil {
		return replay(ctx, api.pool, actor, saved, email)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return types.Created{}, svc.ErrDependencyUnavailable
	}
	api.checks.Add(1)
	if api.checkQuota != nil {
		if failed := api.checkQuota(ctx); failed != nil {
			saved, err := idempotency.Lookup(ctx, api.pool, scope, invitationtest.DeferComparison)
			if errors.Is(err, pgx.ErrNoRows) {
				return types.Created{}, failed
			}
			if err != nil {
				return types.Created{}, svc.ErrDependencyUnavailable
			}
			return replay(ctx, api.pool, actor, saved, email)
		}
	}
	tx, err := api.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return types.Created{}, svc.ErrDependencyUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	saved, inserted, err := invitationtest.SaveTx(ctx, tx, scope, email)
	if err != nil {
		return types.Created{}, err
	}
	if !inserted {
		return replay(ctx, tx, actor, saved, email)
	}
	if api.beforeCommit != nil {
		api.beforeCommit()
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return types.Created{}, err
	}
	if api.afterCommit != nil {
		api.afterCommit(ctx)
	}
	return result(saved)
}

func result(saved idempotency.Receipt) (types.Created, error) {
	var created types.Created
	if saved.ResponseVersion != 1 || saved.HTTPStatus != 201 || json.Unmarshal(saved.Response, &created) != nil {
		return types.Created{}, idempotency.ErrUnresolved
	}
	id, err := uuid.Parse(created.ID)
	if err != nil || id == uuid.Nil || created.ID != id.String() {
		return types.Created{}, idempotency.ErrUnresolved
	}
	return created, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor svc.Actor, saved idempotency.Receipt, email string) (types.Created, error) {
	created, err := result(saved)
	if err != nil {
		return types.Created{}, err
	}
	if err := svc.AuthorizeReplay(ctx, db, actor, created.ID); err != nil {
		return types.Created{}, err
	}
	var original string
	if saved.ComparisonVersion != 1 || json.Unmarshal(saved.Intent, &original) != nil || original == "" {
		return types.Created{}, idempotency.ErrUnresolved
	}
	if original != email {
		return types.Created{}, idempotency.ErrMismatch
	}
	return created, nil
}

func pending(t *testing.T, api *replica, r *http.Request) func(int, string) reply {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	done := make(chan struct{})
	var res *http.Response
	var err error
	go func() {
		defer close(done)
		res, err = api.Client().Do(r.WithContext(ctx))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		if res != nil {
			res.Body.Close()
		}
	})
	return func(status int, code string) reply {
		t.Helper()
		<-done
		if err != nil {
			t.Fatal(err)
		}
		return checkResponse(t, res, status, code)
	}
}

func TestLostInvitationReply(t *testing.T) {
	for _, phase := range []string{"Commit", "HTTP"} {
		t.Run(phase, func(t *testing.T) {
			site := newSite(t)
			gate := site.Cluster.Gate(t, "invitations_app")
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			writer, err := postgres.NewPool(ctx, "invitations", gate.Config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(writer.Close)
			first := site.mount(t, writer, site.team)
			second := site.mount(t, site.App, site.team)
			second.checkQuota = func(context.Context) error { return svc.ErrDependencyUnavailable }
			defer gate.Drop()
			r := site.post(t, first, payload)
			if phase == "Commit" {
				first.beforeCommit = gate.Hold
				done := pending(t, first, r)
				gate.Wait(t)
				site.count(t, 1)
				gate.Drop()
				done(500, "outcome_unknown")
			} else {
				interrupted, cancel := context.WithCancel(ctx)
				defer cancel()
				first.afterCommit = func(ctx context.Context) { cancel(); <-ctx.Done() }
				res, err := first.Client().Do(r.WithContext(interrupted))
				if res != nil {
					res.Body.Close()
				}
				if res != nil || !errors.Is(err, context.Canceled) {
					t.Fatalf("expected a lost HTTP response: %v", err)
				}
			}
			first.Close()
			site.count(t, 1)
			var id string
			if err := site.Admin.QueryRow(t.Context(), "SELECT id FROM app.invitations").Scan(&id); err != nil {
				t.Fatal(err)
			}
			site.exec(t, "UPDATE app.team_members SET active=false")
			send(t, second.Server, site.post(t, second, payload), 403, "forbidden").hides(t, id)
			send(t, second.Server, site.signed(t, request(t, second.Server, "GET", collection+"/"+id, ""), "admin"), 403, "forbidden").hides(t, id)
			if second.reads.Load() != 0 || second.attempts.Load() != 0 {
				t.Fatal("retried while revoked")
			}
			site.exec(t, "UPDATE app.team_members SET active=true")
			if got := create(t, second.Server, site.post(t, second, payload)); got != id || second.checks.Load() != 0 {
				t.Fatal("recovery required quota or returned a different invitation")
			}
			site.count(t, 1)
		})
	}
}

func TestInvitationReadiness(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, site.App, site.team)
	probe := func(path string, status int) {
		t.Helper()
		r := request(t, api.Server, "GET", path, "")
		r.Header.Del("Authorization")
		code := ""
		if status == 503 {
			code = "unavailable"
		}
		send(t, api.Server, r, status, code)
	}
	probe("/readyz", 200)
	id := create(t, api.Server, site.post(t, api, payload))
	for _, priv := range []string{"SELECT (active)", "UPDATE (lock_anchor)"} {
		site.exec(t, "REVOKE "+priv+" ON app.team_members FROM invitations_app")
		if err := site.App.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		probe("/readyz", 503)
		probe("/livez", 200)
		if priv == "SELECT (active)" {
			before := api.reads.Load()
			for _, k := range []string{key, `"30000000-0000-4000-8000-000000000002"`} {
				r := site.post(t, api, payload)
				r.Header.Set("Idempotency-Key", k)
				send(t, api.Server, r, 503, "dependency_unavailable").hides(t, id)
			}
			if api.reads.Load() != before {
				t.Fatal("read with unavailable membership")
			}
		}
		site.exec(t, "GRANT "+priv+" ON app.team_members TO invitations_app")
		probe("/readyz", 200)
	}
	site.exec(t, "REVOKE SELECT ON app.invitations FROM invitations_app")
	for _, body := range []string{payload, changed} {
		send(t, api.Server, site.post(t, api, body), 503, "dependency_unavailable").hides(t, id)
	}
	site.exec(t, "GRANT SELECT ON app.invitations TO invitations_app")
	if create(t, api.Server, site.post(t, api, payload)) != id {
		t.Fatal("did not recover after restoring grants")
	}
	site.exec(t, "UPDATE app.request_receipt SET response_version=2")
	send(t, api.Server, site.post(t, api, payload), 500, "outcome_unknown").hides(t, id)
	site.exec(t, "UPDATE app.request_receipt SET response_version=1")
	site.exec(t, "DELETE FROM app.invitations")
	send(t, api.Server, site.post(t, api, payload), 403, "forbidden").hides(t, id)
	var kept bool
	if err := site.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.request_receipt)=1 AND NOT EXISTS(TABLE app.invitations)`).Scan(&kept); err != nil || !kept || api.checks.Load() != 1 {
		t.Fatal("missing invitation mistaken for a receipt miss")
	}
}

func TestInvitationWinner(t *testing.T) {
	site := newSite(t)
	winner := site.mount(t, site.App, site.team)
	pairs := 0
	for _, tc := range []struct {
		name   string
		failed error
		hide   bool
	}{
		{"SaveTx", nil, false},
		{"SaveTxHidden", nil, true},
		{"QuotaFailure", svc.ErrDependencyUnavailable, false},
		{"QuotaFailureHidden", svc.ErrDependencyUnavailable, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := site.mount(t, site.App, site.team)
			arrived, release := make(chan struct{}, 2), make(chan struct{})
			other.checkQuota = func(ctx context.Context) error {
				arrived <- struct{}{}
				select {
				case <-release:
					return tc.failed
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			k := `"` + uuid.NewString() + `"`
			attempt := func(api *replica, body string) *http.Request {
				r := site.post(t, api, body)
				r.Header.Set("Idempotency-Key", k)
				return r
			}
			equal := pending(t, other, attempt(other, payload))
			unequal := pending(t, other, attempt(other, changed))
			wait, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			for range 2 {
				select {
				case <-arrived:
				case <-wait.Done():
					t.Fatal("contenders did not both miss the receipt")
				}
			}
			id := create(t, winner.Server, attempt(winner, payload))
			pairs++
			if tc.hide {
				site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
			}
			close(release)
			if tc.hide {
				equal(403, "forbidden").hides(t, id)
				unequal(403, "forbidden").hides(t, id)
			} else {
				res := equal(201, "")
				var got types.Created
				if json.Unmarshal(res.body, &got) != nil || got.ID != id || res.header.Get("Location") != collection+"/"+id {
					t.Fatal("contender did not recover the winner")
				}
				unequal(422, "idempotency_payload_mismatch").hides(t, id)
			}
			site.count(t, pairs)
		})
	}
}

func TestInvitationScope(t *testing.T) {
	site := newSite(t)
	team, account := uuid.NewString(), uuid.NewString()
	a := site.mount(t, site.App, site.team)
	b := site.mount(t, site.App, team)
	original := create(t, a.Server, site.post(t, a, payload))
	send(t, b.Server, site.post(t, b, "{"), 403, "forbidden")
	if b.reads.Load() != 0 || b.attempts.Load() != 0 {
		t.Fatal("switched teams without membership")
	}
	site.exec(t, "INSERT INTO app.invitation_accounts VALUES ($1,'peer',$2)", site.issuer.Issuer, account)
	site.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
        VALUES ($1,$2,true,true,true), ($3,$4,true,true,true)`, team, site.account, site.team, account)
	seen := map[string]bool{original: true}
	for _, viewer := range []struct {
		api     *replica
		subject string
	}{{a, "peer"}, {b, "admin"}} {
		s := viewer.api.Server
		signed := func(r *http.Request) *http.Request { return site.signed(t, r, viewer.subject) }
		send(t, s, signed(request(t, s, "GET", collection+"/"+original, "")), 404, "not_found").hides(t, original)
		id := create(t, s, signed(post(t, s, payload)))
		if seen[id] || create(t, s, signed(post(t, s, payload))) != id {
			t.Fatal("receipt crossed a scope or changed on replay")
		}
		seen[id] = true
	}
	site.count(t, 3)
}
