//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"go.yaml.in/yaml/v3"

	orders "example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type workerBinary string

const (
	productionBinary workerBinary = "production"
	faultBinary      workerBinary = "fault"
)

type workerLaunch struct {
	name   string
	binary workerBinary
	env    []string
}

type claimantRole string

const (
	leaderClaimant   claimantRole = "leader"
	followerClaimant claimantRole = "follower"
)

type claimantKill struct {
	proc    *probe.Process
	name    string
	attempt int
	role    claimantRole
	ids     []int64
}

func checkWorker(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestWorkerRecovery(t *testing.T) {
	const (
		shop  = "../orders"
		local = "orders-jobs"
		relay = "orders-worker"
	)
	bin, faults := t.TempDir(), t.TempDir()
	for dir, source := range map[string]string{bin: shop + "/cmd/", faults: shop + "/integration/cmd/"} {
		build := exec.CommandContext(t.Context(), "go", "build", "-tags=integration", "-mod=readonly", "-o", dir+"/",
			source+local, source+relay)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build Orders workers: %v %s", err, out)
		}
	}
	c := pgtest.Start(t)
	c.Provision(t, shop, "orders", "app,worker")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	checkWorker(t, err)
	t.Cleanup(pool.Close)
	ins, err := enqueue.NewInserter()
	checkWorker(t, err)
	schedule := func(delay time.Duration) int64 {
		t.Helper()
		var id int64
		checkWorker(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			check := orders.DraftExpiryCheck{TenantID: uuid.New().String(), DraftID: uuid.New().String(), Revision: 1}
			var due time.Time
			err := tx.QueryRow(ctx, `INSERT INTO app.order_draft
				(tenant_id,draft_id,principal_id,product_id,quantity,amount_minor,currency,offer_revision,expires_at)
				VALUES ($1,$2,$1,$2,1,100,'USD',1,now()+$3::interval) RETURNING expires_at`,
				check.TenantID, check.DraftID, delay).Scan(&due)
			if err != nil {
				return err
			}
			if delay == 0 {
				due = time.Time{}
			}
			inserted, err := ins.InsertTx(ctx, tx, check, &river.InsertOpts{ScheduledAt: due})
			if err == nil {
				id = inserted.Job.ID
			}
			return err
		}))
		return id
	}
	scheduled := schedule(5 * time.Second)
	db, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	checkWorker(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer stop()
		_ = db.Close(cleanCtx)
	})
	record := func(phase string) {
		t.Helper()
		var rows string
		checkWorker(t, db.QueryRow(ctx, `SELECT string_agg(
			format('%s %s attempt %s', kind, state, attempt), ', ' ORDER BY id)
			FROM app.river_job`).Scan(&rows))
		t.Logf("%s — %s", phase, rows)
	}
	await := func(sql string, args ...any) {
		t.Helper()
		pgtest.AwaitSQL(t, db, 30*time.Second, 25*time.Millisecond, sql, args...)
	}
	await(`SELECT state='scheduled' AND scheduled_at>now() AND kind='order_draft_expiry_v1' FROM app.river_job WHERE id=$1`, scheduled)
	record("before relay enrollment")

	checkWorker(t, orders.Save(ctx, pool, uuid.New().String()))
	var pub outbox.PublishEventV1
	var publication int64
	checkWorker(t, db.QueryRow(ctx, `SELECT j.id, j.args FROM app.draft_request d JOIN app.river_job j
		ON j.id=d.publication_job_id AND j.args->>'event_id'=d.event_id::text`).Scan(&publication, &pub))
	b := broker.Start(t)
	for _, name := range []string{local, relay} {
		config := map[string]any{"Postgres": c.Config("orders_worker")}
		if name == relay {
			config["JetStream"] = b.Config(broker.Publisher)
		}
		raw, err := yaml.Marshal(config)
		checkWorker(t, err)
		checkWorker(t, os.WriteFile(bin+"/"+name+".yaml", raw, 0o600))
	}
	binaryDir := func(kind workerBinary) string {
		if kind == faultBinary {
			return faults
		}
		return bin
	}
	refuse := func(name, reason string) {
		t.Helper()
		startup, stopStartup := context.WithTimeout(ctx, 10*time.Second)
		defer stopStartup()
		cmd := exec.CommandContext(startup, bin+"/"+name, "-f", bin+"/"+name+".yaml")
		cmd.Dir, cmd.Env = bin, []string{}
		out, err := cmd.CombinedOutput()
		if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || startup.Err() != nil || !bytes.Contains(out, []byte(reason)) {
			record("unsafe startup")
			t.Fatalf("%s did not refuse startup with %s: %v", name, reason, err)
		}
	}
	start := func(spec workerLaunch) *probe.Process {
		t.Helper()
		env := []string{}
		if len(spec.env) > 0 {
			env = slices.Clone(spec.env)
		}
		return probe.StartProcess(t, probe.ProcessConfig{
			Dir:    bin,
			Env:    env,
			Stderr: os.Stderr,
		}, binaryDir(spec.binary)+"/"+spec.name, "-f", bin+"/"+spec.name+".yaml")
	}
	killClaimant := func(spec claimantKill) {
		t.Helper()
		wantLeader := spec.role == leaderClaimant
		await(`SELECT count(*)=$2 FROM app.river_job
			WHERE id=ANY($1) AND state='running' AND attempt=$3 AND max_attempts>attempt AND EXISTS (
				SELECT FROM app.river_leader WHERE expires_at>now() AND (leader_id=attempted_by[attempt])=$4
			)`, spec.ids, len(spec.ids), spec.attempt, wantLeader)
		record("before killing " + spec.name)
		checkWorker(t, spec.proc.Kill())
		err := spec.proc.Wait()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Fatalf("claimant survived: %v", err)
		}
		if status, ok := exitErr.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
			t.Fatalf("claimant did not exit on SIGKILL: %v", err)
		}
	}
	ageClaims := func(ids ...int64) {
		t.Helper()
		aged, err := db.Exec(ctx, `UPDATE app.river_job SET attempted_at=now()-interval '2 minutes'
			WHERE id=ANY($1) AND state='running' AND max_attempts>attempt`, ids)
		checkWorker(t, err)
		if aged.RowsAffected() != int64(len(ids)) {
			t.Fatal("expected an unfinished claim after SIGKILL")
		}
	}
	stop := func(p *probe.Process) {
		t.Helper()
		checkWorker(t, p.Stop())
	}

	_, err = db.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE id=$1", scheduled)
	checkWorker(t, err)
	await(`SELECT scheduled_at<=now() FROM app.river_job WHERE id=$1`, scheduled)
	for _, privilege := range []string{"UPDATE (status)", "SELECT (expires_at)"} {
		_, err = db.Exec(ctx, "REVOKE "+privilege+" ON app.order_draft FROM orders_worker")
		checkWorker(t, err)
		t.Cleanup(func() {
			cleanCtx, stopClean := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer stopClean()
			_, _ = db.Exec(cleanCtx, "GRANT "+privilege+" ON app.order_draft TO orders_worker")
		})
		refuse(local, "job_access_check_failed")
		await(`SELECT state='scheduled' AND attempt=0 AND max_attempts=1 AND NOT EXISTS (SELECT FROM app.river_leader)
			FROM app.river_job WHERE id=$1`, scheduled)
		record("refused expiry without " + privilege)
		_, err = db.Exec(ctx, "GRANT "+privilege+" ON app.order_draft TO orders_worker")
		checkWorker(t, err)
	}

	holdPublication := "RELAY_BEFORE_PUBLISH_FILE=" + bin + "/publishing"
	killClaimant(claimantKill{
		proc:    start(workerLaunch{name: relay, binary: faultBinary, env: []string{holdPublication}}),
		name:    relay,
		attempt: 1,
		role:    leaderClaimant,
		ids:     []int64{publication},
	})
	ageClaims(publication)
	b.Stop(t)
	cold := start(workerLaunch{name: local, binary: productionBinary})
	await(`SELECT state='completed' AND attempt=1 AND EXISTS(SELECT FROM app.order_draft
		WHERE draft_id::text=args->>'draft_id' AND status='expired' AND revision=2 AND expires_at<=now())
		FROM app.river_job WHERE id=$1`, scheduled)
	await(`SELECT state='available' AND attempt=1 AND args=$2 AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id<>attempted_by[1]
		) FROM app.river_job WHERE id=$1`, publication, pub)
	record("cold start without NATS")
	stop(cold)

	first := start(workerLaunch{name: local, binary: faultBinary, env: []string{"EXPIRY_HOLD_FIRST=1"}})
	interrupted := []int64{schedule(0), schedule(0)}
	await(`SELECT count(*)=2 FROM app.river_job WHERE id=ANY($1) AND state='running'
		AND EXISTS (SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[1])`, interrupted)
	second := start(workerLaunch{name: local, binary: productionBinary})
	peer := schedule(0)
	await(`SELECT state='completed' AND attempt=1 AND EXISTS (
		SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id<>attempted_by[1]
	) FROM app.river_job WHERE id=$1`, peer)
	killClaimant(claimantKill{
		proc:    first,
		name:    local,
		attempt: 1,
		role:    leaderClaimant,
		ids:     interrupted,
	})
	ageClaims(interrupted...)
	await(`SELECT count(*)=2 FROM app.river_job
		WHERE id=ANY($1) AND state='completed' AND attempt=2 AND attempted_by[1]<>attempted_by[2]
		AND attempted_by[2]=(SELECT attempted_by[1] FROM app.river_job WHERE id=$2)
		AND EXISTS (SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[2])
		AND EXISTS (SELECT FROM app.order_draft WHERE draft_id::text=args->>'draft_id'
			AND status='expired' AND revision=2)`, interrupted, peer)
	await(`SELECT state='available' AND attempt=1 AND args=$2 FROM app.river_job WHERE id=$1`, publication, pub)
	record("replacement leader without NATS")
	stop(second)

	b.Restart(t)
	blockedRelay := start(workerLaunch{name: relay, binary: faultBinary, env: []string{holdPublication}})
	await(`SELECT state='running' AND attempt=2 AND EXISTS (
		SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[2]
	) FROM app.river_job WHERE id=$1`, publication)
	last := schedule(0)
	killClaimant(claimantKill{
		proc:    start(workerLaunch{name: local, binary: faultBinary, env: []string{"EXPIRY_HOLD_FIRST=1"}}),
		name:    local,
		attempt: 1,
		role:    followerClaimant,
		ids:     []int64{last},
	})
	killClaimant(claimantKill{
		proc:    blockedRelay,
		name:    relay,
		attempt: 2,
		role:    leaderClaimant,
		ids:     []int64{publication},
	})
	ageClaims(last, publication)
	replacement := start(workerLaunch{name: relay, binary: productionBinary})
	await(`SELECT state='available' AND attempt=1 AND EXISTS (
		SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id<>attempted_by[1]
	) FROM app.river_job WHERE id=$1`, last)
	await(`SELECT state='completed' AND attempt=3 AND args=$2 AND metadata->'publication'->>'stream'='ORDERS'
		AND attempted_by[3]<>attempted_by[2] AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[3])
		FROM app.river_job WHERE id=$1`, publication, pub)
	record("relay leader recovered both queues")
	stop(replacement)
	finisher := start(workerLaunch{name: local, binary: productionBinary})
	await(`SELECT state='completed' AND attempt=2 AND attempted_by[2]<>attempted_by[1]
		AND attempted_by[2]<>(SELECT attempted_by[3] FROM app.river_job WHERE id=$2)
		FROM app.river_job WHERE id=$1`, last, publication)
	stop(finisher)
	observer, err := jetstream.Open(ctx, b.Config(broker.Recovery))
	checkWorker(t, err)
	t.Cleanup(observer.Conn.Close)
	stream, err := observer.JS.Stream(ctx, pub.Destination)
	checkWorker(t, err)
	streamInfo, err := stream.Info(ctx)
	checkWorker(t, err)
	rawMsg, err := stream.GetMsg(ctx, 1)
	checkWorker(t, err)
	if streamInfo.State.Msgs != 1 || streamInfo.State.LastSeq != 1 || rawMsg.Header.Get("ce-id") != pub.EventID {
		t.Fatalf("expected one original publication for %s, msgs=%d last=%d ce-id=%q",
			pub.EventID, streamInfo.State.Msgs, streamInfo.State.LastSeq, rawMsg.Header.Get("ce-id"))
	}
	await(`SELECT count(*)=7 AND count(*) FILTER (WHERE state='completed')=6
		AND count(*) FILTER (WHERE kind='order_draft_expiry_v1' AND state='scheduled' AND attempt=0)=1
		AND (SELECT count(*)=5 FROM app.order_draft WHERE status='expired' AND revision=2)
		AND EXISTS (SELECT FROM app.river_job WHERE id=$1 AND (metadata->'publication'->>'sequence')::bigint=1)
		FROM app.river_job`, publication)
	record("JetStream confirmed original event")

	_, err = db.Exec(ctx, `INSERT INTO app.river_job(kind,queue,args,state,attempt,max_attempts,attempted_at)
		VALUES ('unrecognized_v2','other','{}','running',1,5,now()-interval '2 minutes')`)
	checkWorker(t, err)
	for _, name := range []string{local, relay} {
		refuse(name, "job_kind_unregistered")
		await(`SELECT state='running' AND attempt=1 AND NOT EXISTS (SELECT FROM app.river_leader)
			FROM app.river_job WHERE kind='unrecognized_v2'`)
		record(name + " refused unknown kind")
	}
}
