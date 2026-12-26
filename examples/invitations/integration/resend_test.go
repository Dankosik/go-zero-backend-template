//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

func TestInvitationResend(t *testing.T) {
	s := newDispatchSuite(t)
	ctx := t.Context()
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	s.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, actor.TenantID, actor.PrincipalID)
	opened, err := svc.WithMail(producer.Attach).Open(s.app)
	check(t, err)
	t.Cleanup(opened.Close)
	check(t, opened.CheckStartup(ctx))
	service, err := svc.NewServiceContext(4096, actor.TenantID, opened.Service())
	check(t, err)
	key := uuid.New().String()
	initial, _, err := service.Create(ctx, actor, key, email)
	check(t, err)
	if replay, outcome, err := service.Create(ctx, actor, key, email); err != nil || replay != initial || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("replayed create = %+v, %s, %v", replay, outcome, err)
	}
	var first string
	check(t, s.admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE delivery_key=$1", "invitation:"+initial.ID).Scan(&first))
	accepted, outcome, err := service.Resend(ctx, actor, key, initial.ID)
	check(t, err)
	if outcome != idempotency.OutcomeCreated || accepted.InvitationID != initial.ID || !strict.ValidUUID(accepted.RequestID) || accepted.RequestID == key {
		t.Fatalf("resend = %+v, %s", accepted, outcome)
	}
	if replay, outcome, err := service.Resend(ctx, actor, key, initial.ID); err != nil || replay != accepted || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("replayed resend = %+v, %s, %v", replay, outcome, err)
	}
	var second string
	check(t, s.admin.QueryRow(ctx, `SELECT delivery_id FROM app.mail_deliveries
		WHERE source_id=$1 AND delivery_key=$2`, initial.ID, "invitation:resend:"+accepted.RequestID).Scan(&second))
	if second == first {
		t.Fatal("resend replaced the initial delivery")
	}
	s.mailSrv.queue(second, stubMailAction{dropAfterAccept: true})
	s.runUntil(t, s.client, `SELECT count(*)=2 AND bool_and(status='sent')
		FROM app.mail_deliveries WHERE source_id=$1`, initial.ID)
	for id, calls := range map[string]int{first: 1, second: 2} {
		m, ok := s.mailSrv.byKey(id)
		if !ok || len(m.To) != 1 || m.To[0] != email || !strings.Contains(m.Text, initial.ID) || s.mailSrv.callsFor(id) != calls {
			t.Fatalf("delivery %s: got %+v after %d calls", id, m, s.mailSrv.callsFor(id))
		}
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.invitations)=1
		AND (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.mail_deliveries)=2
		AND (SELECT count(*) FROM app.river_job)=2`)

	s.exec(t, "REVOKE UPDATE (requested_at) ON app.invitation_resends FROM invitations_app")
	if opened.Ready(ctx) || opened.CheckStartup(ctx) == nil {
		t.Fatal("resend ready without cooldown update privileges")
	}
	s.exec(t, "GRANT UPDATE (requested_at) ON app.invitation_resends TO invitations_app")
	if !opened.Ready(ctx) {
		t.Fatal("restored cooldown update privileges did not restore readiness")
	}

	id := initial.ID
	requireRefusal := func(who svc.Actor, key, target string, want error) {
		t.Helper()
		if got, outcome, err := service.Resend(ctx, who, key, target); !errors.Is(err, want) || got != (svc.ResendAccepted{}) || outcome != "" {
			t.Fatalf("want %v, got %+v, %s, %v", want, got, outcome, err)
		}
	}
	requireRefusal(actor, key, missingID, idempotency.ErrMismatch)
	s.exec(t, "UPDATE app.request_receipt SET intent=to_jsonb($1::text) WHERE operation='invitations.resend'", missingID)
	requireRefusal(actor, key, missingID, idempotency.ErrUnresolved)
	s.exec(t, "UPDATE app.request_receipt SET intent=to_jsonb($1::text) WHERE operation='invitations.resend'", id)
	requireRefusal(actor, uuid.New().String(), missingID, svc.ErrForbidden)
	for _, other := range []svc.Actor{
		{TenantID: uuid.New().String(), PrincipalID: actor.PrincipalID},
		{TenantID: actor.TenantID, PrincipalID: uuid.New().String()},
	} {
		s.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
			VALUES ($1,$2,true,true,true)`, other.TenantID, other.PrincipalID)
		requireRefusal(other, key, id, svc.ErrForbidden)
	}
	s.exec(t, "UPDATE app.team_members SET can_invite=false")
	requireRefusal(actor, key, missingID, svc.ErrReplayDenied)
	requireRefusal(actor, uuid.New().String(), id, svc.ErrForbidden)
	s.exec(t, "UPDATE app.team_members SET can_invite=true")
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '58 seconds'")
	next := uuid.New().String()
	requireRefusal(actor, next, id, svc.ErrResendLimited)
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	s.exec(t, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_app")
	if _, _, err := service.Resend(ctx, actor, next, id); err == nil {
		t.Fatal("accepted resend without a River job")
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.mail_deliveries)=2 AND (SELECT count(*) FROM app.river_job)=2
		AND requested_at<=clock_timestamp()-interval '60 seconds' FROM app.invitation_resends`)
	s.exec(t, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app")
	race := s.concurrentResends(t, actor, id, [2]string{next, next})
	check(t, race[0].err)
	check(t, race[1].err)
	if race[1].outcome != idempotency.OutcomeReplayedRace || race[0].accepted != race[1].accepted || race[0].accepted == accepted {
		t.Fatalf("same key = %+v", race)
	}
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	race = s.concurrentResends(t, actor, id, [2]string{uuid.New().String(), uuid.New().String()})
	if !errors.Is(race[1].err, svc.ErrResendLimited) || race[1].accepted != (svc.ResendAccepted{}) {
		t.Fatalf("different keys = %+v", race)
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.request_receipt)=4
		AND (SELECT count(*) FROM app.mail_deliveries)=4 AND (SELECT count(*) FROM app.river_job)=4`)
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	s.lostResendCommit(t, service, actor, id)
	s.exec(t, "UPDATE app.invitations SET access_revoked=true")
	requireRefusal(actor, key, id, svc.ErrReplayDenied)
	requireRefusal(actor, key, missingID, svc.ErrReplayDenied)
	requireRefusal(actor, uuid.New().String(), id, svc.ErrForbidden)
	s.runUntil(t, s.client, `SELECT count(*)=3 AND bool_and(status='cancelled' AND last_error_code='revoked')
		FROM app.mail_deliveries WHERE delivery_id NOT IN ($1,$2)`, first, second)
	if s.mailSrv.callsTotal() != 3 {
		t.Fatal("revoked invitation contacted provider")
	}
}

type resendResult struct {
	accepted svc.ResendAccepted
	outcome  idempotency.Outcome
	err      error
}

func resendService(t *testing.T, pool *pgxpool.Pool, actor svc.Actor) *svc.ServiceContext {
	t.Helper()
	opened, err := svc.WithMail(producer.Attach).Open(pool)
	check(t, err)
	t.Cleanup(opened.Close)
	check(t, pool.Ping(t.Context()))
	service, err := svc.NewServiceContext(4096, actor.TenantID, opened.Service())
	check(t, err)
	return service
}

func (s *dispatchSuite) concurrentResends(t *testing.T, actor svc.Actor, id string, keys [2]string) [2]resendResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	misses := make(chan struct{}, 2)
	start := make(chan struct{})
	var results [2]resendResult
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for i, k := range keys {
		pool := newSingleSlot(t, s.cluster.Config("invitations_app"), &ownershipTracer{onLookupMiss: func() {
			misses <- struct{}{}
			select {
			case <-start:
			case <-ctx.Done():
			}
		}})
		service := resendService(t, pool, actor)
		workers.Go(func() {
			results[i].accepted, results[i].outcome, results[i].err = service.Resend(ctx, actor, k, id)
		})
	}
	for range keys {
		select {
		case <-misses:
		case <-ctx.Done():
			t.Fatal("both requests must observe a missing receipt")
		}
	}
	close(start)
	workers.Wait()
	if results[1].outcome == idempotency.OutcomeCreated {
		results[0], results[1] = results[1], results[0]
	}
	if results[0].outcome != idempotency.OutcomeCreated {
		t.Fatalf("no creation: %+v", results)
	}
	return results
}

func (s *dispatchSuite) lostResendCommit(t *testing.T, service *svc.ServiceContext, actor svc.Actor, id string) {
	t.Helper()
	ctx := t.Context()
	gate := s.cluster.Gate(t, "invitations_app")
	pool := newSingleSlot(t, gate.Config, &ownershipTracer{commitHook: gate.Hold})
	gated := resendService(t, pool, actor)
	k := uuid.New().String()
	var lost resendResult
	var worker sync.WaitGroup
	worker.Go(func() { lost.accepted, lost.outcome, lost.err = gated.Resend(ctx, actor, k, id) })
	defer func() {
		gate.Drop()
		worker.Wait()
	}()
	gate.Wait(t)
	var requestID string
	check(t, s.admin.QueryRow(ctx, `SELECT response->>'request_id' FROM app.request_receipt
		WHERE operation='invitations.resend' AND idempotency_key=$1`, k).Scan(&requestID))
	gate.Drop()
	worker.Wait()
	if !errors.Is(lost.err, postgres.ErrCommitUnknown) || lost.accepted != (svc.ResendAccepted{}) {
		t.Fatalf("lost response = %+v", lost)
	}
	got, outcome, err := service.Resend(ctx, actor, k, id)
	if err != nil || outcome != idempotency.OutcomeReplayed || got.RequestID != requestID || got.InvitationID != id {
		t.Fatalf("recovered %+v, %s, %v, want request %s", got, outcome, err, requestID)
	}
}
