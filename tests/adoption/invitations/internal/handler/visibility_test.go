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
	reject(svc.NewServiceContext(4096, trust, profile, "", db.App, create))
	reject(svc.NewServiceContext(4096, trust, profile, team, nil, create))
	reject(svc.NewServiceContext(4096, trust, profile, team, db.App, nil))
	service, err := svc.NewServiceContext(4096, trust, profile, team, db.App, create)
	if err != nil {
		t.Fatal(err)
	}
	auth := service.Auth
	service.Auth = func(next http.HandlerFunc) http.HandlerFunc {
		return auth(func(w http.ResponseWriter, r *http.Request) {
			next(w, r.WithContext(t.Context()))
		})
	}
	var reads atomic.Int32
	s := mountInvitations(t, service, nil, &reads)
	r := post(t, s, "{")
	r.Header.Set("Authorization", "Bearer "+provider.Access(t, "author", "session", profile.Audience))
	send(t, s, r, 500, "internal")
	if reads.Load() != 0 {
		t.Fatal("read an invitation without the verified caller")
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
	var revoke atomic.Bool
	get := service.Get
	service.Get = func(ctx context.Context, who svc.Actor, id string) (types.Invitation, error) {
		if revoke.Swap(false) {
			if _, err := db.Admin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true"); err != nil {
				return types.Invitation{}, err
			}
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
	concealed := func() {
		t.Helper()
		hidden := read(id, 404, "not_found")
		hidden.hides(t, id)
		missing := read(missingID, 404, "not_found")
		for _, response := range []reply{hidden, missing} {
			response.header.Del("Date")
			response.header.Del("Traceparent")
		}
		if !reflect.DeepEqual(hidden, missing) {
			t.Fatal("hidden and absent invitations returned different responses")
		}
	}
	read(id, 200, "")
	revoke.Store(true)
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
