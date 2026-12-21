//go:build messaging

package svc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/adoption/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestMembershipRevocation(t *testing.T) {
	db := invitationtest.Start(t)
	for _, tc := range []struct {
		name        string
		revoke      string
		writerFirst bool
		release     func(context.Context, pgx.Tx) error
		wantErr     error
		wantRows    int
		canInvite   bool
		canRead     bool
	}{
		{name: "revocation commits first", revoke: "can_invite", release: postgres.Commit, wantErr: svc.ErrForbidden, canRead: true},
		{name: "deactivation commits first", revoke: "active", release: postgres.Commit, wantErr: svc.ErrForbidden},
		{name: "read revocation commits first", revoke: "can_read_invitations", release: postgres.Commit, wantErr: svc.ErrForbidden},
		{name: "creation commits first", revoke: "can_invite", writerFirst: true, release: postgres.Commit, wantRows: 1, canRead: true},
		{name: "revocation rolls back", revoke: "can_invite", release: postgres.Rollback, wantRows: 1, canInvite: true, canRead: true},
		{name: "lock wait expires", revoke: "can_invite", wantErr: svc.ErrDependencyUnavailable, canRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			observer, err := db.Admin.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer observer.Release()
			member := svc.Actor{TenantID: uuid.NewString(), PrincipalID: uuid.NewString()}
			scope := idempotency.Scope{
				TenantID: member.TenantID, PrincipalID: member.PrincipalID,
				Operation: string(svc.CreateInvitation), Key: uuid.NewString(),
			}
			if _, err := observer.Exec(ctx, `INSERT INTO app.team_members
				(team_id,account_id,active,can_invite,can_read_invitations)
				VALUES ($1,$2,true,true,true)`, member.TenantID, member.PrincipalID); err != nil {
				t.Fatal(err)
			}
			m, err := svc.ReadMembership(ctx, db.App, member)
			if err != nil || !m.Allows(svc.CreateInvitation) {
				t.Fatalf("early admission got %+v, %v", m, err)
			}

			writer := beginMembershipTx(t, db.App)
			revoker := beginMembershipTx(t, db.Admin)
			if _, err := writer.Exec(ctx, "SET LOCAL lock_timeout='1s'; SET LOCAL statement_timeout='1500ms'"); err != nil {
				t.Fatal(err)
			}
			create := func(ctx context.Context) error {
				receipt, inserted, err := invitationtest.SaveTx(ctx, writer, scope, "member@example.test")
				if err == nil && (!inserted || receipt.HTTPStatus != 201) {
					return errors.New("expected a fresh creation")
				}
				if err != nil && (inserted || receipt.Response != nil) {
					return errors.New("refused creation returned a result")
				}
				return err
			}
			revoke := func(ctx context.Context) error {
				_, err := revoker.Exec(ctx, `UPDATE app.team_members SET `+tc.revoke+`=false
					WHERE team_id=$1 AND account_id=$2`, member.TenantID, member.PrincipalID)
				return err
			}
			holder, waiter := revoker, writer
			first, second := revoke, create
			if tc.writerFirst {
				holder, waiter = writer, revoker
				first, second = create, revoke
			}
			if err := first(ctx); err != nil {
				t.Fatal(err)
			}
			err = contendMembership(t, ctx, observer.Conn(), holder, waiter, second, tc.release)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("waiting transaction got %v, want %v", err, tc.wantErr)
			}
			finish := postgres.Commit
			if err != nil {
				finish = postgres.Rollback
			}
			if err := finish(ctx, waiter); err != nil {
				t.Fatal(err)
			}
			if tc.release == nil {
				if err := postgres.Commit(ctx, holder); err != nil {
					t.Fatal(err)
				}
			}

			var invitations, receipts int
			if err := observer.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM app.invitations WHERE team_id=$1),
				(SELECT count(*) FROM app.request_receipt WHERE tenant_id=$1)`,
				member.TenantID).Scan(&invitations, &receipts); err != nil {
				t.Fatal(err)
			}
			if invitations != tc.wantRows || receipts != tc.wantRows {
				t.Fatalf("invitations=%d receipts=%d, want %d each", invitations, receipts, tc.wantRows)
			}
			m, err = svc.ReadMembership(ctx, db.App, member)
			if err != nil || m.Allows(svc.CreateInvitation) != tc.canInvite || m.Allows(svc.GetInvitation) != tc.canRead {
				t.Fatalf("next admission got %+v, %v", m, err)
			}
			if !tc.canInvite {
				got, inserted, err := invitationtest.SaveTx(ctx, beginMembershipTx(t, db.App), scope, "member@example.test")
				if !errors.Is(err, svc.ErrForbidden) || inserted || got.Response != nil {
					t.Fatalf("same key after revocation returned inserted=%t, err=%v", inserted, err)
				}
			}
		})
	}
}

func contendMembership(t *testing.T, parent context.Context, observer *pgx.Conn, holder, waiter pgx.Tx,
	contend func(context.Context) error, release func(context.Context, pgx.Tx) error) error {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	holderPID, waiterPID := holder.Conn().PgConn().PID(), waiter.Conn().PgConn().PID()
	var result error
	done := make(chan struct{})
	go func() {
		defer close(done)
		result = contend(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for {
		var waiting, writing bool
		err := observer.QueryRow(ctx, `SELECT $1::integer=ANY(pg_blocking_pids($2)),
			EXISTS (SELECT FROM pg_locks WHERE pid=$2 AND mode='RowExclusiveLock'
				AND relation IN ('app.request_receipt'::regclass, 'app.invitations'::regclass))`,
			holderPID, waiterPID).Scan(&waiting, &writing)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			if writing {
				t.Fatal("started writing the receipt or invitation before the membership lock")
			}
			break
		}
		select {
		case <-done:
			t.Fatalf("contender finished without waiting for membership: %v", result)
		case <-time.After(time.Millisecond):
		}
	}
	if release != nil {
		if err := release(ctx, holder); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	return result
}
