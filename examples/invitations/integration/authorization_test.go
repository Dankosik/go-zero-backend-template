//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"

	invapi "example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func captureLogs(t testing.TB) *probe.SyncBuffer {
	t.Helper()
	buf := &probe.SyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

const changed = `{"email":"second@example.test"}`

type invitationSite struct {
	*testDB
	issuer        *identitytest.Provider
	team, account string
	mail          bool
}

func (site *invitationSite) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := site.Admin.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func newSite(t *testing.T) *invitationSite {
	t.Helper()
	return seedSite(t, startDB(t))
}

func newMailSite(t *testing.T) *invitationSite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")
	site := seedSite(t, openDB(t, cluster))
	site.mail = true
	return site
}

func seedSite(t *testing.T, db *testDB) *invitationSite {
	t.Helper()
	site := &invitationSite{
		testDB: db,
		issuer: identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create"),
		team:   uuid.New().String(), account: uuid.New().String(),
	}
	site.exec(t, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", site.issuer.Issuer, site.account)
	site.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
        VALUES ($1,$2,true,true,true)`, site.team, site.account)
	return site
}

func openInvitations(t *testing.T, pool *pgxpool.Pool, mail bool, hook svc.EnqueueTx) *svc.OpenedInvitations {
	t.Helper()
	profile := svc.WithDelivery(func(extra *proc.Scope, pool *pgxpool.Pool) (svc.EnqueueTx, error) {
		return hook, nil
	})
	if mail {
		profile = svc.WithMail(func(extra *proc.Scope, pool *pgxpool.Pool) (svc.EnqueueMailTx, error) {
			enqueue, err := producer.Attach(extra, pool)
			if err != nil || hook == nil {
				return enqueue, err
			}
			return func(ctx context.Context, tx pgx.Tx, mail notice.Mail) error {
				if err := enqueue(ctx, tx, mail); err != nil {
					return err
				}
				return hook(ctx, tx, mail.InvitationID)
			}, nil
		})
	}
	opened, err := profile.Open(pool)
	check(t, err)
	t.Cleanup(opened.Close)
	return opened
}

type replica struct {
	*httptest.Server
	reads, attempts, writes atomic.Int32
	beforeCommit            func() error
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
	api := new(replica)
	opened := openInvitations(t, pool, site.mail, func(context.Context, pgx.Tx, string) error {
		api.writes.Add(1)
		if api.beforeCommit != nil {
			return api.beforeCommit()
		}
		return nil
	})
	service, err := newServiceContext(4096, trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, team, opened.Service())
	if err != nil {
		t.Fatal(err)
	}
	create := service.Create
	service.Create = func(ctx context.Context, actor svc.Actor, key, email string) (invapi.Created, idempotency.Outcome, error) {
		api.attempts.Add(1)
		result, outcome, err := create(ctx, actor, key, email)
		if err == nil && api.afterCommit != nil {
			api.afterCommit(ctx)
		}
		return result, outcome, err
	}
	if err := opened.CheckStartup(t.Context()); err != nil {
		t.Fatal(err)
	}
	ready := func(ctx context.Context) bool {
		return trust.Ready(ctx) == nil && opened.Ready(ctx)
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

func (site *invitationSite) countNow(t *testing.T) int {
	t.Helper()
	var n int
	check(t, site.Admin.QueryRow(t.Context(), `SELECT count(*) FROM app.invitations`).Scan(&n))
	return n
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
	if site.mail {
		var ok bool
		check(t, site.Admin.QueryRow(t.Context(), `SELECT
			(SELECT count(*) FROM app.mail_deliveries) = $1 AND (SELECT count(*) FROM app.river_job) = $1
			AND count(DISTINCT i.id) = $1 FROM app.invitations i
			JOIN app.mail_deliveries d ON d.source_id = i.id AND d.delivery_key = 'invitation:' || i.id::text
			JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE j.kind='mail_send_v1' AND j.queue='mail'`, n).Scan(&ok))
		if !ok {
			t.Fatalf("expected one delivery and job per invitation for %d invitations", n)
		}
	}
}

func TestProtectedInvitation(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	site := newSite(t)
	api := site.mount(t, site.App, site.team)
	logs := captureLogs(t)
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
	site.exec(t, "REVOKE SELECT ON app.request_receipt FROM invitations_app")
	send(t, api.Server, site.post(t, api, `{"email":"guest@outside.test"}`), 403, "forbidden")
	if api.reads.Load() == 0 || api.attempts.Load() != 1 || api.writes.Load() != 0 {
		t.Fatal("recipient denial must reach the operation without starting a write")
	}
	send(t, api.Server, site.post(t, api, payload), 503, "dependency_unavailable")
	site.exec(t, "GRANT SELECT ON app.request_receipt TO invitations_app")
	site.count(t, 0)
	id := create(t, api.Server, site.post(t, api, payload))
	if api.attempts.Load() != 3 || api.writes.Load() != 1 {
		t.Fatal("expected one creation and follow-up")
	}
	site.count(t, 1)
	get := func() *http.Request {
		return request(t, api.Server, "GET", collection+"/"+id, "")
	}
	checkRead := func(r *http.Request) {
		t.Helper()
		res := send(t, api.Server, r, 200, "")
		var current invapi.Invitation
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
	if api.reads.Load() != before || api.attempts.Load() != 3 {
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
	if api.writes.Load() != 1 {
		t.Fatal("repeated the follow-up while recovering an existing decision")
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
		{401, "unauthorized"},
		{403, "forbidden"},
		{403, "forbidden"},
		{403, "forbidden"},
		{403, "forbidden"},
		{503, "dependency_unavailable"},
		{201, ""},
		{200, ""},
		{403, "forbidden"},
		{403, "forbidden"},
		{403, "forbidden"},
		{200, ""},
		{404, "not_found"},
		{403, "forbidden"},
		{403, "forbidden"},
		{201, ""},
		{422, "idempotency_payload_mismatch"},
		{503, "dependency_unavailable"},
		{503, "dependency_unavailable"},
		{403, "forbidden"},
	})
	var sourceUnavailable, otherAuthErrors int64
	for _, dp := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total") {
		if reason, ok := dp.Attributes.Value(attribute.Key("access.reason")); ok && reason.AsString() == "source_unavailable" {
			sourceUnavailable += dp.Value
		} else {
			otherAuthErrors += dp.Value
		}
	}
	if sourceUnavailable != 2 || otherAuthErrors != 0 {
		t.Fatalf("auth_source_errors_total source_unavailable=%d other=%d, want 2 and 0", sourceUnavailable, otherAuthErrors)
	}
	site.count(t, 1)
	var dbOpRef string
	if err := site.Admin.QueryRow(t.Context(), `SELECT left(encode(sha256(convert_to(
		'v1|' || tenant_id || '|' || principal_id || '|' || operation || '|' || idempotency_key,
		'UTF8')), 'hex'), 16) FROM app.request_receipt`).Scan(&dbOpRef); err != nil {
		t.Fatal(err)
	}
	wantOpRef := idempotency.Scope{
		TenantID: site.team, PrincipalID: site.account,
		Operation: string(svc.CreateInvitation), Key: strings.Trim(key, `"`),
	}.Ref()
	if dbOpRef != wantOpRef || !strings.Contains(signals, `"op_ref":"`+wantOpRef+`"`) || !strings.Contains(signals, `"phase":"membership"`) || !strings.Contains(signals, `"cause":"`+pgerrcode.InsufficientPrivilege+`"`) {
		t.Fatalf("missing correlated op_ref %q (db=%q) or membership 42501 diagnostic", wantOpRef, dbOpRef)
	}
	requireInvitationOutcomes(t, signals, wantOpRef, "denied", "unavailable", "created", "denied", "denied", "replayed", "mismatch")
	outcomes := map[string]int64{}
	for _, p := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		outcome, _ := p.Attributes.Value("op_outcome")
		outcomes[outcome.AsString()] += p.Value
	}
	if !maps.Equal(outcomes, map[string]int64{"denied": 3, "created": 1, "replayed": 1, "mismatch": 1}) {
		t.Fatalf("idempotency outcomes for protected creation = %v", outcomes)
	}
}

func requireInvitationOutcomes(t *testing.T, logs, ref string, want ...string) {
	t.Helper()
	var got []string
	for line := range strings.Lines(logs) {
		var event struct {
			Msg     string `json:"msg"`
			Ref     string `json:"op_ref"`
			Outcome string `json:"op_outcome"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "create invitation" && ref != "" && event.Ref == ref {
			got = append(got, event.Outcome)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("logged creation outcomes = %q, want %q", got, want)
	}
}

type accessOutcome struct {
	Status int    `json:"status"`
	Code   string `json:"code"`
}

func checkAccessLog(t *testing.T, signals string, want []accessOutcome) {
	t.Helper()
	var got []accessOutcome
	for line := range strings.Lines(signals) {
		var event struct {
			Msg string `json:"msg"`
			accessOutcome
		}
		if json.Unmarshal([]byte(line), &event) != nil {
			t.Fatal("invalid log record")
		}
		if event.Msg == "http request" {
			got = append(got, event.accessOutcome)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("final decisions = %v, want %v", got, want)
	}
}

func newServiceContext(maxBytes int64, trust *identity.Trust, profile identity.Profile, team string, inv svc.Invitations) (*svc.ServiceContext, error) {
	auth, err := identity.Bearer(trust, profile, string(svc.GetInvitation))
	if err != nil {
		return nil, err
	}
	service, err := svc.NewServiceContext(maxBytes, team, inv)
	if err != nil {
		return nil, err
	}
	require := service.Auth
	service.Auth = func(next http.Handler) http.Handler { return auth(require(next)) }
	return service, nil
}

func pending(t *testing.T, api *replica, r *http.Request) func(int, string) reply {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	done := make(chan struct{})
	var res *http.Response
	var err error
	go func() {
		defer close(done)
		res, err = api.Client().Do(r.WithContext(ctx)) //nolint:bodyclose // closed in t.Cleanup and checkResponse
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
			site := newMailSite(t)
			gate := site.Cluster.Gate(t, "invitations_app")
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			writer := openPool(t, "invitations", gate.Config)
			first := site.mount(t, writer, site.team)
			second := site.mount(t, site.App, site.team)
			second.beforeCommit = func() error { return svc.ErrDependencyUnavailable }
			logs := captureLogs(t)
			defer gate.Drop()
			r := site.post(t, first, payload)
			if phase == "Commit" {
				first.beforeCommit = func() error { gate.Hold(); return nil }
				done := pending(t, first, r)
				gate.Wait(t)
				site.count(t, 1)
				gate.Drop()
				var id string
				if err := site.Admin.QueryRow(t.Context(), "SELECT id FROM app.invitations").Scan(&id); err != nil {
					t.Fatal(err)
				}
				done(500, "outcome_unknown").hides(t, id)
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
			if got := create(t, second.Server, site.post(t, second, payload)); got != id || second.writes.Load() != 0 {
				t.Fatal("recovery repeated a follow-up or returned a different invitation")
			}
			site.count(t, 1)
			wantOpRef := idempotency.Scope{
				TenantID: site.team, PrincipalID: site.account,
				Operation: string(svc.CreateInvitation), Key: strings.Trim(key, `"`),
			}.Ref()
			if !strings.Contains(logs.String(), `"op_ref":"`+wantOpRef+`"`) || !strings.Contains(logs.String(), `"op_outcome":"replayed"`) {
				t.Fatalf("missing correlated recovery logs for op_ref %s", wantOpRef)
			}
			if phase == "Commit" && !strings.Contains(logs.String(), `"op_outcome":"unknown"`) {
				t.Fatalf("missing unknown outcome on commit-unknown request")
			}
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
	site.issuer.Down(true)
	site.issuer.Advance(time.Hour)
	probe("/readyz", 503)
	probe("/livez", 200)
	site.issuer.Down(false)
	site.issuer.Advance(time.Minute)
	probe("/readyz", 200)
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
		} else if m, err := (svc.Invitations{DB: site.App}).ReadMembership(t.Context(), svc.Actor{TenantID: site.team, PrincipalID: site.account}); err != nil || !m.Allows(svc.CreateInvitation) {
			t.Fatalf("ordinary read requires lock privileges, got %+v, %v", m, err)
		}
		site.exec(t, "GRANT "+priv+" ON app.team_members TO invitations_app")
		probe("/readyz", 200)
	}
	site.exec(t, "REVOKE SELECT (email) ON app.invitations FROM invitations_app")
	for _, body := range []string{payload, changed} {
		send(t, api.Server, site.post(t, api, body), 503, "dependency_unavailable").hides(t, id)
	}
	site.exec(t, "GRANT SELECT (email) ON app.invitations TO invitations_app")
	if create(t, api.Server, site.post(t, api, payload)) != id {
		t.Fatal("did not recover after restoring grants")
	}
	site.exec(t, "UPDATE app.request_receipt SET response_version=2")
	send(t, api.Server, site.post(t, api, payload), 500, "outcome_unknown").hides(t, id)
	site.exec(t, "UPDATE app.request_receipt SET response_version=1")
	site.exec(t, "UPDATE app.request_receipt SET comparison_version=2")
	send(t, api.Server, site.post(t, api, changed), 500, "outcome_unknown").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=true")
	send(t, api.Server, site.post(t, api, changed), 403, "forbidden").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=false")
	site.exec(t, "UPDATE app.request_receipt SET comparison_version=1")
	send(t, api.Server, site.post(t, api, `{"email":"alex@EXAMPLE.TEST"}`), 422, "idempotency_payload_mismatch").hides(t, id)
	for _, grant := range []string{"SELECT", "INSERT"} {
		site.exec(t, "REVOKE "+grant+" ON app.request_receipt FROM invitations_app")
		probe("/readyz", 503)
		if grant == "SELECT" {
			send(t, api.Server, site.post(t, api, payload), 503, "dependency_unavailable").hides(t, id)
		}
		site.exec(t, "GRANT "+grant+" ON app.request_receipt TO invitations_app")
		probe("/readyz", 200)
	}
	site.count(t, 1)
	site.exec(t, "DELETE FROM app.invitations")
	send(t, api.Server, site.post(t, api, payload), 403, "forbidden").hides(t, id)
	var kept bool
	if err := site.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.request_receipt)=1 AND NOT EXISTS(TABLE app.invitations)`).Scan(&kept); err != nil || !kept || api.writes.Load() != 1 {
		t.Fatal("missing invitation mistaken for a receipt miss")
	}
}

func TestInvitationRollback(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, site.App, site.team)
	api.beforeCommit = func() error { return errors.New("required follow-up failed") }
	send(t, api.Server, site.post(t, api, payload), 500, "internal")
	site.count(t, 0)
	replacement := site.mount(t, site.App, site.team)
	id := create(t, replacement.Server, site.post(t, replacement, payload))
	if got := create(t, api.Server, site.post(t, api, payload)); got != id || api.writes.Load() != 1 {
		t.Fatal("retry after rollback did not recover the replacement decision")
	}
	site.count(t, 1)
}

type holdWriter struct {
	arrived chan struct{}
	release chan struct{}
}

func (h *holdWriter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if fields := strings.Fields(q.SQL); len(fields) > 0 && strings.EqualFold(fields[0], "BEGIN") {
		select {
		case h.arrived <- struct{}{}:
		case <-ctx.Done():
		}
		select {
		case <-h.release:
		case <-ctx.Done():
		}
	}
	return ctx
}

func (*holdWriter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestInvitationWinner(t *testing.T) {
	site := newMailSite(t)
	winner := site.mount(t, site.App, site.team)
	for _, tc := range []struct {
		name string
		hide bool
	}{
		{"SaveTx", false},
		{"SaveTxHidden", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeCount := site.countNow(t)
			hold := &holdWriter{make(chan struct{}, 2), make(chan struct{})}
			releaseHold := sync.OnceFunc(func() { close(hold.release) })
			defer releaseHold()
			cfg := site.App.Config()
			cfg.ConnConfig.Tracer = hold
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			check(t, err)
			t.Cleanup(pool.Close)
			other := site.mount(t, pool, site.team)
			logs := captureLogs(t)
			k := `"` + uuid.New().String() + `"`
			attempt := func(api *replica, body string) *http.Request {
				r := site.post(t, api, body)
				r.Header.Set("Idempotency-Key", k)
				return r
			}
			equal := pending(t, other, attempt(other, payload))
			unequal := pending(t, other, attempt(other, changed))
			t.Cleanup(releaseHold)
			wait, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			for range 2 {
				select {
				case <-hold.arrived:
				case <-wait.Done():
					t.Fatal("contenders did not both miss the receipt")
				}
			}
			id := create(t, winner.Server, attempt(winner, payload))
			if tc.hide {
				site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
			}
			releaseHold()
			if tc.hide {
				equal(403, "forbidden").hides(t, id)
				unequal(403, "forbidden").hides(t, id)
			} else {
				res := equal(201, "")
				var got invapi.Created
				if json.Unmarshal(res.body, &got) != nil || got.ID != id || res.header.Get("Location") != collection+"/"+id {
					t.Fatal("contender did not recover the winner")
				}
				unequal(422, "idempotency_payload_mismatch").hides(t, id)
			}
			if other.writes.Load() != 0 {
				t.Fatal("contender repeated the winner's follow-up")
			}
			if !tc.hide && (!strings.Contains(logs.String(), `"op_outcome":"replayed_race"`) || !strings.Contains(logs.String(), `"phase":"replay"`)) {
				t.Fatalf("missing SaveTx race replay diagnostic")
			}
			site.count(t, beforeCount+1)
		})
	}
}

func TestInvitationScope(t *testing.T) {
	site := newSite(t)
	team, account := uuid.New().String(), uuid.New().String()
	a := site.mount(t, site.App, site.team)
	b := site.mount(t, site.App, team)
	const scopeKey = `"30000000-0000-4000-8000-0000000000cd"`
	attempt := func(api *replica, subject, value string) string {
		t.Helper()
		r := site.signed(t, post(t, api.Server, payload), subject)
		r.Header.Set("Idempotency-Key", value)
		return create(t, api.Server, r)
	}
	original := attempt(a, "admin", scopeKey)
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
		send(t, s, site.signed(t, request(t, s, "GET", collection+"/"+original, ""), viewer.subject), 404, "not_found").hides(t, original)
		id := attempt(viewer.api, viewer.subject, scopeKey)
		if seen[id] || attempt(viewer.api, viewer.subject, strings.ToUpper(scopeKey)) != id {
			t.Fatal("receipt crossed a scope or changed on replay")
		}
		seen[id] = true
	}
	site.count(t, 3)
}
