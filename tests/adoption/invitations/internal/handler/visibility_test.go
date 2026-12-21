//go:build messaging

package handler_test

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/adoption/invitations/internal/svc"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx/logtest"
)

func invitationIssuer(t *testing.T) (*identitytest.Provider, *identity.Trust, identity.Profile) {
	t.Helper()
	profile := identity.Profile{ClientID: "web", Audience: "invitations"}
	p := identitytest.New(t, profile.ClientID, profile.Audience, "invitations.get invitations.create")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: p.Issuer, Roots: p.Roots, Now: p.Now, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return p, trust, profile
}

func TestInvitationAssembly(t *testing.T) {
	db := invitationtest.Start(t)
	provider, trust, profile := invitationIssuer(t)
	team := uuid.NewString()
	create := func(context.Context, svc.Actor, string, string) (types.Created, error) {
		t.Error("operation reached without a verified caller")
		return types.Created{}, svc.ErrForbidden
	}
	reject := func(service *svc.ServiceContext, err error) {
		t.Helper()
		if err == nil || service != nil {
			t.Fatal("assembled an incomplete protected service")
		}
	}
	reject(svc.NewServiceContext(0, trust, profile, team, db.App, create))
	reject(svc.NewServiceContext(4096, nil, profile, team, db.App, create))
	reject(svc.NewServiceContext(4096, trust, identity.Profile{}, team, db.App, create))
	for _, invalidTeam := range []string{"", "00000000-0000-0000-0000-000000000000", "B2000000-0000-4000-8000-000000000001"} {
		reject(svc.NewServiceContext(4096, trust, profile, invalidTeam, db.App, create))
	}
	reject(svc.NewServiceContext(4096, trust, profile, team, nil, create))
	reject(svc.NewServiceContext(4096, trust, profile, team, db.App, nil))
	service, err := svc.NewServiceContext(4096, trust, profile, team, db.App, create)
	if err != nil {
		t.Fatal(err)
	}
	logs := logtest.NewCollector(t)
	var reads atomic.Int32
	check := func(change func(context.Context) context.Context, status int, code string) {
		t.Helper()
		modified := *service
		modified.Auth = func(next http.HandlerFunc) http.HandlerFunc {
			return service.Auth(func(w http.ResponseWriter, r *http.Request) {
				next(w, r.WithContext(change(r.Context())))
			})
		}
		s := mountInvitations(t, &modified, nil, &reads)
		r := post(t, s, "{")
		r.Header.Set("Authorization", "Bearer "+provider.Access(t, "author", "session", profile.Audience))
		send(t, s, r, status, code)
		s.Close()
	}
	check(func(context.Context) context.Context { return t.Context() }, 500, "internal")
	check(func(ctx context.Context) context.Context {
		expired, cancel := context.WithTimeout(ctx, -time.Second)
		cancel()
		return expired
	}, 504, "timeout")
	check(func(ctx context.Context) context.Context {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		return canceled
	}, 500, "internal")
	checkAccessLog(t, logs.String(), []accessOutcome{
		{500, "unknown", "missing_caller"},
		{504, "user", "source_timeout"},
		{500, "", ""},
	})
	if reads.Load() != 0 {
		t.Fatal("read an invitation before verifying access")
	}
}

func TestInvitationVisibilityAfterAdmission(t *testing.T) {
	db := invitationtest.Start(t)
	provider, trust, profile := invitationIssuer(t)
	ctx := t.Context()
	actor := svc.Actor{TenantID: uuid.NewString(), PrincipalID: uuid.NewString()}
	id := uuid.NewString()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Admin.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,false,true)`, actor.TenantID, actor.PrincipalID)
	exec(`INSERT INTO app.invitations (team_id,id,created_by,email)
		VALUES ($1,$2,$3,$4)`, actor.TenantID, id, actor.PrincipalID, email)
	exec(`INSERT INTO app.invitation_accounts (issuer,subject,account_id)
		VALUES ($1,'author',$2)`, provider.Issuer, actor.PrincipalID)
	service, err := svc.NewServiceContext(4096, trust, profile, actor.TenantID, db.App,
		func(context.Context, svc.Actor, string, string) (types.Created, error) {
			return types.Created{}, errors.New("unexpected create")
		})
	if err != nil {
		t.Fatal(err)
	}
	revoke := make(chan string, 1)
	var lookups atomic.Int32
	get := service.Get
	service.Get = func(ctx context.Context, who svc.Actor, id string) (types.Invitation, error) {
		lookups.Add(1)
		select {
		case sql := <-revoke:
			if _, err := db.Admin.Exec(ctx, sql); err != nil {
				return types.Invitation{}, err
			}
		default:
		}
		return get(ctx, who, id)
	}
	s := mountInvitations(t, service, nil, new(atomic.Int32))
	token := provider.Access(t, "author", "session", profile.Audience)
	read := func(target string, status int, code string) reply {
		t.Helper()
		r := request(t, s, "GET", collection+"/"+target, "")
		r.Header.Set("Authorization", "Bearer "+token)
		return send(t, s, r, status, code)
	}
	read(id, 200, "")
	missing := read(missingID, 404, "not_found")
	missing.header.Del("Date")
	missing.header.Del("Traceparent")
	concealed := func() {
		t.Helper()
		hidden := read(id, 404, "not_found")
		hidden.hides(t, id)
		hidden.header.Del("Date")
		hidden.header.Del("Traceparent")
		if !reflect.DeepEqual(hidden, missing) {
			t.Fatal("hidden and absent invitations returned different responses")
		}
	}
	for _, right := range []string{"active", "can_read_invitations"} {
		revoke <- "UPDATE app.team_members SET " + right + "=false"
		concealed()
		before := lookups.Load()
		read(id, 403, "forbidden").hides(t, id)
		if lookups.Load() != before {
			t.Fatalf("looked up an invitation after revoking %s", right)
		}
		exec("UPDATE app.team_members SET " + right + "=true")
		read(id, 200, "")
	}
	revoke <- "UPDATE app.invitations SET access_revoked=true"
	concealed()
	exec("UPDATE app.invitations SET access_revoked=false")
	read(id, 200, "")
	exec("UPDATE app.invitations SET created_by=$1", uuid.NewString())
	concealed()
	exec("UPDATE app.invitations SET created_by=$1, team_id=$2", actor.PrincipalID, uuid.NewString())
	concealed()
	exec("UPDATE app.invitations SET team_id=$1", actor.TenantID)
	read(id, 200, "")
	exec("REVOKE SELECT ON app.invitations FROM invitations_app")
	read(id, 503, "dependency_unavailable").hides(t, id)
	read(missingID, 503, "dependency_unavailable").hides(t, missingID)
	if !errors.Is(svc.CheckInvitations(ctx, db.App), svc.ErrDependencyUnavailable) {
		t.Fatal("ready without the invitation projection")
	}
	exec("UPDATE app.team_members SET can_read_invitations=false")
	for _, target := range []string{id, missingID, "bad"} {
		read(target, 403, "forbidden")
	}
	exec("UPDATE app.team_members SET can_read_invitations=true")
	exec("GRANT SELECT ON app.invitations TO invitations_app")
	read(id, 200, "")
	exec("REVOKE SELECT ON app.invitation_accounts FROM invitations_app")
	read(id, 503, "dependency_unavailable").hides(t, id)
	read(missingID, 503, "dependency_unavailable").hides(t, missingID)
	if !errors.Is(svc.CheckInvitations(ctx, db.App), svc.ErrDependencyUnavailable) {
		t.Fatal("ready without the account projection")
	}
	exec("GRANT SELECT ON app.invitation_accounts TO invitations_app")
	if err := svc.CheckInvitations(ctx, db.App); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE app.invitation_accounts SET issuer='https://other.example.test/realms/test'")
	read(id, 403, "forbidden")
	exec("UPDATE app.invitation_accounts SET issuer=$1", provider.Issuer)
	read(id, 200, "")
}
