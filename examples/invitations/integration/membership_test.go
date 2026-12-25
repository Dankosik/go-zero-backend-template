//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/postgres"
)

func TestCurrentMembership(t *testing.T) {
	db := startDB(t)
	ctx := t.Context()
	check(t, svc.CheckMembership(ctx, db.App))
	member := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	reader := svc.Actor{TenantID: uuid.New().String(), PrincipalID: member.PrincipalID}
	outsider := svc.Actor{TenantID: member.TenantID, PrincipalID: uuid.New().String()}
	if _, err := db.Admin.Exec(ctx, `INSERT INTO app.team_members
		(team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true), ($3,$2,true,false,true)`,
		member.TenantID, member.PrincipalID, reader.TenantID); err != nil {
		t.Fatal(err)
	}
	expect := func(actor svc.Actor, want svc.Membership) {
		t.Helper()
		if got, err := svc.ReadMembership(ctx, db.App, actor); err != nil || got != want {
			t.Fatalf("got membership %+v, %v, want %+v", got, err, want)
		}
	}
	expect(member, svc.Membership{Active: true, CanInvite: true, CanRead: true})
	if got, err := svc.ReadMembership(ctx, db.App, outsider); !errors.Is(err, svc.ErrForbidden) || got != (svc.Membership{}) {
		t.Fatalf("absent membership got %+v, %v", got, err)
	}
	if _, err := db.Admin.Exec(ctx, `INSERT INTO app.team_members
		(team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,false,false,false)`, outsider.TenantID, outsider.PrincipalID); err != nil {
		t.Fatal(err)
	}
	expect(outsider, svc.Membership{})
	expect(reader, svc.Membership{Active: true, CanRead: true})
	if _, err := db.Admin.Exec(ctx, "UPDATE app.team_members SET active=false WHERE team_id=$1", member.TenantID); err != nil {
		t.Fatal(err)
	}
	expect(member, svc.Membership{CanInvite: true, CanRead: true})
	expect(reader, svc.Membership{Active: true, CanRead: true})
	expired, cancel := context.WithTimeout(ctx, -time.Second)
	defer cancel()
	if got, err := svc.ReadMembership(expired, db.App, reader); !errors.Is(err, svc.ErrSourceTimeout) || !errors.Is(err, svc.ErrDependencyTimeout) || got != (svc.Membership{}) {
		t.Fatalf("expired membership read got %+v, %v", got, err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if got, err := svc.ReadMembership(canceled, db.App, reader); !errors.Is(err, context.Canceled) || errors.Is(err, svc.ErrDependencyUnavailable) || got != (svc.Membership{}) {
		t.Fatalf("canceled membership read got %+v, %v", got, err)
	}
	expect(reader, svc.Membership{Active: true, CanRead: true})
}

func TestMembershipGrants(t *testing.T) {
	db := startDB(t)
	ctx := t.Context()
	member := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	if _, err := db.Admin.Exec(ctx, `INSERT INTO app.team_members
		(team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,false,true)`, member.TenantID, member.PrincipalID); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{"UPDATE app.team_members SET can_invite=true", "DELETE FROM app.team_members"} {
		_, err := db.App.Exec(ctx, statement)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected insufficient privilege for %s, got %v", statement, err)
		}
		var invited bool
		if err := db.Admin.QueryRow(ctx, "SELECT can_invite FROM app.team_members").Scan(&invited); err != nil || invited {
			t.Fatalf("membership changed after %s, can_invite=%v err=%v", statement, invited, err)
		}
	}
	if _, err := db.Admin.Exec(ctx, "UPDATE app.team_members SET can_invite=true"); err != nil {
		t.Fatal(err)
	}
	if err := svc.CheckMembership(ctx, db.App); err != nil {
		t.Fatal(err)
	}
	for _, privilege := range []string{
		"SELECT (team_id)", "SELECT (account_id)", "SELECT (active)", "SELECT (can_invite)",
		"SELECT (can_read_invitations)", "UPDATE (lock_anchor)",
	} {
		t.Run(privilege, func(t *testing.T) {
			if _, err := db.Admin.Exec(ctx, "REVOKE "+privilege+" ON app.team_members FROM invitations_app"); err != nil {
				t.Fatal(err)
			}
			if err := db.App.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			if err := svc.CheckMembership(ctx, db.App); !errors.Is(err, svc.ErrDependencyUnavailable) {
				t.Fatalf("readiness without %s got %v", privilege, err)
			}
			m, err := svc.ReadMembership(ctx, db.App, member)
			if privilege == "UPDATE (lock_anchor)" {
				if err != nil || !m.Allows(svc.CreateInvitation) {
					t.Fatalf("ordinary read requires lock privileges, got %+v, %v", m, err)
				}
			} else if !errors.Is(err, svc.ErrDependencyUnavailable) || m != (svc.Membership{}) {
				t.Fatalf("read without %s got %+v, %v", privilege, m, err)
			}
			tx := beginMembershipTx(t, db.App)
			if err := svc.RecheckCreateTx(ctx, tx, member); !errors.Is(err, svc.ErrDependencyUnavailable) {
				t.Fatalf("lock without %s got %v", privilege, err)
			}
			if err := postgres.Rollback(ctx, tx); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Admin.Exec(ctx, "GRANT "+privilege+" ON app.team_members TO invitations_app"); err != nil {
				t.Fatal(err)
			}
			if err := svc.CheckMembership(ctx, db.App); err != nil {
				t.Fatal(err)
			}
			if err := svc.RecheckCreateTx(ctx, beginMembershipTx(t, db.App), member); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func beginMembershipTx(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := postgres.Rollback(t.Context(), tx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Error(err)
		}
	})
	return tx
}
