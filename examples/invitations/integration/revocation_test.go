//go:build integration

package integration_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/postgres"
)

func TestMembershipRevocation(t *testing.T) {
	db := startDB(t)
	check(t, svc.CheckMembership(t.Context(), db.App))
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
			member := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
			key := uuid.New().String()
			if _, err := observer.Exec(ctx, `INSERT INTO app.team_members
				(team_id,account_id,active,can_invite,can_read_invitations)
				VALUES ($1,$2,true,true,true)`, member.TenantID, member.PrincipalID); err != nil {
				t.Fatal(err)
			}
			inv := svc.Invitations{DB: db.App}
			m, err := inv.ReadMembership(ctx, member)
			if err != nil || !m.Allows(svc.CreateInvitation) {
				t.Fatalf("early admission got %+v, %v", m, err)
			}

			revoker := beginMembershipTx(t, db.Admin)
			revoke := func() {
				if _, err := revoker.Exec(ctx, `UPDATE app.team_members SET `+tc.revoke+`=false
					WHERE team_id=$1 AND account_id=$2`, member.TenantID, member.PrincipalID); err != nil {
					t.Fatal(err)
				}
			}
			writing := make(chan struct{})
			revokerPID := revoker.Conn().PgConn().PID()
			if tc.writerFirst {
				opened := openInvitations(t, db.App, false, func(work context.Context, tx pgx.Tx, _ string) error {
					close(writing)
					return waitForMembershipLock(work, observer.Conn(), tx.Conn().PgConn().PID(), revokerPID)
				})
				inv = opened.Service()
			} else {
				revoke()
			}
			var createErr error
			var id string
			done := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				defer close(done)
				got, _, err := inv.Create(ctx, member, key, "member@example.test")
				id, createErr = got.ID, err
			})
			defer func() {
				cancel()
				cleanCtx, cleanCancel := cleanupCtx(t)
				defer cleanCancel()
				_ = postgres.Rollback(cleanCtx, revoker)
				wg.Wait()
			}()
			if tc.writerFirst {
				select {
				case <-writing:
					revoke()
				case <-done:
					t.Fatalf("creation finished before lock probe: %v", createErr)
				}
			} else if err := waitForMembershipLock(ctx, observer.Conn(), revokerPID, 0); err != nil {
				t.Fatal(err)
			}
			if tc.release != nil {
				if err := tc.release(ctx, revoker); err != nil {
					t.Fatal(err)
				}
			}
			wg.Wait()
			if !errors.Is(createErr, tc.wantErr) || (id != "") != (tc.wantRows == 1) {
				t.Fatalf("creation returned id=%q err=%v, want rows=%d err=%v", id, createErr, tc.wantRows, tc.wantErr)
			}
			if tc.release == nil {
				if err := postgres.Commit(ctx, revoker); err != nil {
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
			m, err = inv.ReadMembership(ctx, member)
			if err != nil || m.Allows(svc.CreateInvitation) != tc.canInvite || m.Allows(svc.GetInvitation) != tc.canRead {
				t.Fatalf("next admission got %+v, %v", m, err)
			}
			if !tc.canInvite {
				got, _, err := inv.Create(ctx, member, key, "member@example.test")
				if !errors.Is(err, svc.ErrForbidden) || got.ID != "" {
					t.Fatalf("same key after revocation returned %+v, err=%v", got, err)
				}
			}
		})
	}
}

func waitForMembershipLock(ctx context.Context, observer *pgx.Conn, holder, waiter uint32) error {
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		var writing bool
		err := observer.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_locks l WHERE l.pid=a.pid AND mode='RowExclusiveLock'
			AND relation IN ('app.request_receipt'::regclass, 'app.invitations'::regclass))
			FROM pg_stat_activity a WHERE ($2::integer=0 OR a.pid=$2) AND $1::integer=ANY(pg_blocking_pids(a.pid))`,
			holder, waiter).Scan(&writing)
		if errors.Is(err, pgx.ErrNoRows) {
			return struct{}{}, err
		}
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if writing {
			return struct{}{}, backoff.Permanent(errors.New("started writing the receipt or invitation before the membership lock"))
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)), backoff.WithMaxElapsedTime(0))
	return err
}

func beginMembershipTx(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		if err := postgres.Rollback(cleanCtx, tx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Error(err)
		}
	})
	return tx
}
