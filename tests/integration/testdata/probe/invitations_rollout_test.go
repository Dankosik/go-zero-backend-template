//go:build integration

package probe_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
)

const (
	rolloutV1Base = "https://127.0.0.1:8443"
	rolloutV2Base = "https://127.0.0.1:8444"
	rolloutKeyA   = "30000000-0000-4000-8000-000000000011"
	rolloutKeyB   = "30000000-0000-4000-8000-000000000012"
	rolloutKeyC   = "30000000-0000-4000-8000-000000000013"
	rolloutKeyD   = "30000000-0000-4000-8000-000000000014"
	rolloutEmailD = "guest+rollout@example.test"
)

func mustCreatedID(t *testing.T, r reply) string {
	t.Helper()
	var created struct {
		ID string `json:"id"`
	}
	if r.err != nil || r.status != 201 || json.Unmarshal([]byte(r.body), &created) != nil || len(created.ID) != 36 {
		t.Fatalf("creation failed: HTTP %d body=%q err=%v", r.status, r.body, r.err)
	}
	return created.ID
}

func receiptID(t *testing.T, admin *pgx.Conn, key string) string {
	t.Helper()
	var id string
	if err := admin.QueryRow(t.Context(), `SELECT response->>'id' FROM app.request_receipt WHERE idempotency_key=$1`, key).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestRolloutCreateA(t *testing.T) {
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v1.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	idA := mustCreatedID(t, v1.request(ctx, invitationsPath, rolloutKeyA, invitationEmail))
	checkDecision(t, admin, rolloutKeyA, idA)
	v1.request(ctx, invitationsPath+"/"+idA, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idA, invitationEmail))
}

func TestRolloutV1ServesA(t *testing.T) {
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v1.ready(t)
	idA := receiptID(t, invitationAdmin(t), rolloutKeyA)
	v1.request(t.Context(), invitationsPath+"/"+idA, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idA, invitationEmail))
}

func TestRolloutOverlap(t *testing.T) {
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v2 := invitationClientAt(t, rolloutV2Base, "/run/probe/token2")
	v1.ready(t)
	v2.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	idA := receiptID(t, admin, rolloutKeyA)
	wantA := fmt.Sprintf(`{"id":%q,"email":%q}`, idA, invitationEmail)
	v1.request(ctx, invitationsPath+"/"+idA, "", "").expect(t, 200, wantA)
	v2.request(ctx, invitationsPath+"/"+idA, "", "").expect(t, 200, wantA)
	v2.request(ctx, invitationsPath, rolloutKeyA, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, idA))
	assertSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.invitations) AND (SELECT count(*)=1 FROM app.request_receipt)`)
	assertSQL(t, admin, `SELECT count(*) BETWEEN 2 AND 4 FROM pg_stat_activity WHERE usename='invitations_app'`)
}

func TestRolloutCommitLossDrain(t *testing.T) {
	listener := listenRelay(t)
	defer listener.Close()
	hub := openRelay(t, listener)
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v2 := invitationClientAt(t, rolloutV2Base, "/run/probe/token2")
	v1.ready(t)
	v2.ready(t)
	ctx := t.Context()
	operator, observer := invitationAdmin(t), invitationAdmin(t)
	idA := receiptID(t, observer, rolloutKeyA)
	pidV1 := appPIDForConfig(t, "/config/v1.yaml")
	commitBarrier(t, operator, "invitations")
	done := v1.submit(t, ctx, rolloutKeyB)
	observeCommit(t, observer, operator.PgConn().PID(), "invitations_app")

	if syscall.Kill(pidV1, syscall.SIGTERM) != nil {
		t.Fatal("could not signal v1")
	}
	drainCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	r, err := backoff.Retry(drainCtx, func() (reply, error) {
		r := v1.request(drainCtx, "/readyz", "", "")
		if r.status == 503 {
			return r, nil
		}
		return r, fmt.Errorf("v1 readiness stayed %d after TERM", r.status)
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal(err)
	}
	r.expect(t, 503, "unavailable")
	v1.request(ctx, "/livez", "", "").expect(t, 200, "")
	v1.request(ctx, invitationsPath, rolloutKeyC, invitationEmail).expect(t, 503, "unavailable")
	v2.request(ctx, "/readyz", "", "").expect(t, 200, "")
	v2.request(ctx, invitationsPath+"/"+idA, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idA, invitationEmail))

	hub.hold.Store(true)
	assertSQL(t, operator, "SELECT pg_advisory_unlock(711)")
	hub.observed(t)
	assertSQL(t, observer, `SELECT (SELECT count(*)=2 FROM app.invitations) AND (SELECT count(*)=2 FROM app.request_receipt)`)
	idB := receiptID(t, observer, rolloutKeyB)
	checkDecision(t, observer, rolloutKeyB, idB)
	lost := <-done
	lost.expect(t, 500, "outcome_unknown")
	if strings.Contains(lost.body, idB) {
		t.Fatal("outcome_unknown disclosed invitation B ID")
	}
	execSQL(t, operator, "DROP TRIGGER commit_barrier ON app.invitations; DROP FUNCTION app.commit_barrier()")
}

func TestRolloutRecoverPreCommit(t *testing.T) {
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v2 := invitationClientAt(t, rolloutV2Base, "/run/probe/token2")
	v1.ready(t)
	v2.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	idB := receiptID(t, admin, rolloutKeyB)

	v2.request(ctx, invitationsPath, rolloutKeyB, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, idB))
	v2.request(ctx, invitationsPath+"/"+idB, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idB, invitationEmail))
	assertSQL(t, admin, `SELECT (SELECT count(*)=2 FROM app.invitations) AND (SELECT count(*)=2 FROM app.request_receipt)`)

	execSQL(t, admin, `CREATE FUNCTION app.fail_precommit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'rollout precommit fault' USING ERRCODE='57014';
		END; $$;
		CREATE TRIGGER fail_precommit BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.fail_precommit()`)
	defer execCleanupSQL(t, admin, "DROP TRIGGER IF EXISTS fail_precommit ON app.invitations; DROP FUNCTION IF EXISTS app.fail_precommit()")
	v1.request(ctx, invitationsPath, rolloutKeyC, invitationEmail).expect(t, 504, "timeout")
	assertSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$1)
		AND (SELECT count(*)=2 FROM app.invitations) AND (SELECT count(*)=2 FROM app.request_receipt)`, rolloutKeyC)
	execSQL(t, admin, "DROP TRIGGER fail_precommit ON app.invitations; DROP FUNCTION app.fail_precommit()")

	idC := mustCreatedID(t, v2.request(ctx, invitationsPath, rolloutKeyC, invitationEmail))
	checkDecision(t, admin, rolloutKeyC, idC)
	v2.request(ctx, invitationsPath, rolloutKeyC, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, idC))
	assertSQL(t, admin, `SELECT (SELECT count(*)=3 FROM app.invitations) AND (SELECT count(*)=3 FROM app.request_receipt)`)

	idD := mustCreatedID(t, v2.request(ctx, invitationsPath, rolloutKeyD, rolloutEmailD))
	assertSQL(t, admin, `SELECT count(*)=1 AND bool_and(i.id=$1 AND i.email=$2 AND i.team_id=$3 AND i.created_by=$4
		AND NOT i.access_revoked AND r.operation='invitations.create' AND r.comparison_version=1 AND r.intent=to_jsonb(i.email)
		AND r.response_version=1 AND r.http_status=201 AND r.response=jsonb_build_object('id',i.id))
		FROM app.request_receipt r JOIN app.invitations i ON i.id::text=r.response->>'id'
			AND i.team_id=r.tenant_id AND i.created_by=r.principal_id
		WHERE r.idempotency_key=$5`, idD, rolloutEmailD, team, author, rolloutKeyD)
	v2.request(ctx, invitationsPath+"/"+idD, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idD, rolloutEmailD))
	mismatch := v2.request(ctx, invitationsPath, rolloutKeyB, "changed@example.test")
	mismatch.expect(t, 422, "idempotency_payload_mismatch")
	if strings.Contains(mismatch.body, idB) {
		t.Fatal("mismatch disclosed ID")
	}
	assertSQL(t, admin, `SELECT (SELECT count(*)=4 FROM app.invitations) AND (SELECT count(*)=4 FROM app.request_receipt)`)
}

func TestRolloutCompatibleRollback(t *testing.T) {
	v1 := invitationClientAt(t, rolloutV1Base, "/run/probe/token")
	v1.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	for _, key := range []string{rolloutKeyA, rolloutKeyB, rolloutKeyC} {
		id := receiptID(t, admin, key)
		v1.request(ctx, invitationsPath+"/"+id, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, id, invitationEmail))
		v1.request(ctx, invitationsPath, key, invitationEmail).expect(t, 201, fmt.Sprintf(`{"id":%q}`, id))
	}
	idD := receiptID(t, admin, rolloutKeyD)
	v1.request(ctx, invitationsPath+"/"+idD, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idD, rolloutEmailD))
	denied := v1.request(ctx, invitationsPath, rolloutKeyD, rolloutEmailD)
	denied.expect(t, 403, "forbidden")
	if strings.Contains(denied.body, idD) {
		t.Fatal("policy-incompatible v1 rollback disclosed D ID")
	}
	assertSQL(t, admin, `SELECT (SELECT count(*)=4 FROM app.invitations) AND (SELECT count(*)=4 FROM app.request_receipt)`)
}

func TestRolloutPolicyForwardRecovery(t *testing.T) {
	v2 := invitationClientAt(t, rolloutV2Base, "/run/probe/token2")
	v2.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	idD := receiptID(t, admin, rolloutKeyD)
	v2.request(ctx, invitationsPath, rolloutKeyD, rolloutEmailD).expect(t, 201, fmt.Sprintf(`{"id":%q}`, idD))
	v2.request(ctx, invitationsPath+"/"+idD, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, idD, rolloutEmailD))
	assertSQL(t, admin, `SELECT (SELECT count(*)=4 FROM app.invitations) AND (SELECT count(*)=4 FROM app.request_receipt)`)
}
