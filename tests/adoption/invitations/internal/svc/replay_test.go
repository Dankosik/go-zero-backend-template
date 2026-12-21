//go:build messaging

package svc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/adoption/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestAuthorizeReplay(t *testing.T) {
	db := invitationtest.Start(t)
	ctx := t.Context()
	actor := svc.Actor{TenantID: uuid.NewString(), PrincipalID: uuid.NewString()}
	savedID := uuid.NewString()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Admin.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	denied := func(err error) {
		t.Helper()
		if !errors.Is(err, svc.ErrReplayDenied) || !errors.Is(err, svc.ErrForbidden) || errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("got %v, want replay denial without receipt miss", err)
		}
	}

	colleague := svc.Actor{TenantID: actor.TenantID, PrincipalID: uuid.NewString()}
	otherTeam := svc.Actor{TenantID: uuid.NewString(), PrincipalID: actor.PrincipalID}
	for _, admin := range []svc.Actor{actor, colleague, otherTeam} {
		exec(`INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
			VALUES ($1, $2, true, true, true)`, admin.TenantID, admin.PrincipalID)
	}
	exec(`INSERT INTO app.invitations (team_id, created_by, id, email)
		VALUES ($1, $2, $3, 'alex@example.test'), ($1, $2, $4, 'pat@example.test')`,
		actor.TenantID, actor.PrincipalID, savedID, uuid.NewString())
	if err := svc.AuthorizeReplay(ctx, db.App, actor, savedID); err != nil {
		t.Fatal(err)
	}
	denied(svc.AuthorizeReplay(ctx, db.App, colleague, savedID))
	denied(svc.AuthorizeReplay(ctx, db.App, otherTeam, savedID))

	tx := beginMembershipTx(t, db.App)
	exec("UPDATE app.team_members SET can_invite=false WHERE team_id=$1 AND account_id=$2", actor.TenantID, actor.PrincipalID)
	if got, err := (svc.Invitations{DB: db.App}).Get(ctx, actor, savedID); err != nil || got.ID != savedID {
		t.Fatalf("read after create revoked got %+v, %v", got, err)
	}
	denied(svc.AuthorizeReplay(ctx, tx, actor, savedID))
	exec("UPDATE app.team_members SET can_invite=true WHERE team_id=$1 AND account_id=$2", actor.TenantID, actor.PrincipalID)
	if err := svc.AuthorizeReplay(ctx, tx, actor, savedID); err != nil {
		t.Fatal(err)
	}

	exec("UPDATE app.invitations SET access_revoked=true WHERE id=$1", savedID)
	denied(svc.AuthorizeReplay(ctx, tx, actor, savedID))
	exec("UPDATE app.invitations SET access_revoked=false WHERE id=$1", savedID)
	if err := svc.AuthorizeReplay(ctx, db.App, actor, savedID); err != nil {
		t.Fatal(err)
	}

	expired, cancel := context.WithTimeout(ctx, -time.Second)
	defer cancel()
	if err := svc.AuthorizeReplay(expired, db.App, actor, savedID); !errors.Is(err, svc.ErrDependencyTimeout) {
		t.Fatalf("expired replay authorization returned %v", err)
	}
	exec("REVOKE SELECT ON app.invitations FROM invitations_app")
	if err := svc.AuthorizeReplay(ctx, db.App, actor, savedID); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("unavailable replay authorization returned %v", err)
	}
	exec("GRANT SELECT ON app.invitations TO invitations_app")
	if err := svc.AuthorizeReplay(ctx, db.App, actor, savedID); err != nil {
		t.Fatal(err)
	}

	exec("DELETE FROM app.invitations WHERE id=$1", savedID)
	denied(svc.AuthorizeReplay(ctx, db.App, actor, savedID))
}
