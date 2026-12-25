//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/oidc"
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

func TestInvitationVisibilityAfterAdmission(t *testing.T) {
	db := startDB(t)
	provider, trust, profile := invitationIssuer(t)
	ctx := t.Context()
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	id := uuid.New().String()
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
	service, err := newServiceContext(4096, trust, profile, actor.TenantID, svc.Invitations{DB: db.App})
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
		if !maps.EqualFunc(hidden.header, missing.header, slices.Equal) || !bytes.Equal(hidden.body, missing.body) || hidden.closed != missing.closed {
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
	exec("UPDATE app.invitations SET created_by=$1", uuid.New().String())
	concealed()
	exec("UPDATE app.invitations SET created_by=$1, team_id=$2", actor.PrincipalID, uuid.New().String())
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

	t.Run("missingCallerFailsClosed", func(t *testing.T) {
		unwrapped, err := svc.NewServiceContext(4096, actor.TenantID, svc.Invitations{DB: db.App})
		if err != nil {
			t.Fatal(err)
		}
		var authorizeCalls atomic.Int32
		origAuthz := unwrapped.Authorize
		unwrapped.Authorize = func(ctx context.Context, action svc.Action) (svc.Actor, error) {
			authorizeCalls.Add(1)
			return origAuthz(ctx, action)
		}
		var reads atomic.Int32
		logs := safelogtest.Capture(t)
		unprotected := mountInvitations(t, unwrapped, nil, &reads)
		defer unprotected.Close()

		getReq := request(t, unprotected, "GET", collection+"/"+id, "")
		getReq.Header.Set("Authorization", "Bearer "+token)
		send(t, unprotected, getReq, 500, "internal").hides(t, id)

		postReq := post(t, unprotected, payload)
		postReq.Header.Set("Authorization", "Bearer "+token)
		send(t, unprotected, postReq, 500, "internal").hides(t, id)

		unprotected.Close()
		if authorizeCalls.Load() != 0 || reads.Load() != 0 {
			t.Fatalf("requireCaller let request reach Authorize (%d) or read body (%d)", authorizeCalls.Load(), reads.Load())
		}
		checkAccessLog(t, logs.String(), []accessOutcome{
			{500, "unknown", "missing_caller"},
			{500, "unknown", "missing_caller"},
		})
	})
}
