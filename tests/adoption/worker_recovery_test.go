//go:build messaging

package adoption_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type reminder struct {
	Operation string `json:"operation"`
}

func (reminder) Kind() string { return "reminders_task_v1" }

func checkWorker(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (root exportedProduct) workerFixture(t *testing.T, name string, edits map[string]string) {
	t.Helper()
	file := string(root) + "/services/reminders/cmd/" + name + "/main.go"
	data, err := os.ReadFile(file)
	checkWorker(t, err)
	source := string(data)
	for old, updated := range edits {
		if strings.Count(source, old) != 1 {
			t.Fatalf("expected one %q in %s", old, file)
		}
		source = strings.Replace(source, old, updated, 1)
	}
	checkWorker(t, os.WriteFile(file, []byte(source), 0600))
}

const deliverReminder = `if (job.Args.Operation == "first" || job.Args.Operation == "second") && job.Attempt == 1 {
	<-ctx.Done()
	return ctx.Err()
}
return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "INSERT INTO app.delivered (operation) VALUES ($1) ON CONFLICT DO NOTHING", job.Args.Operation); err != nil {
		return err
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if done.State != "completed" {
		return errors.New("reminder not completed")
	}
	return nil
})`

func remindersProduct(t *testing.T) exportedProduct {
	t.Helper()
	product := exportedProduct(t.TempDir() + "/product")
	exportedProduct("../..").command(t, "", "go", "run", "./dev/generator", "new-project", "example.org/tester", string(product), "--jobs", "--outbox")
	product.command(t, "", "just", "add-service", "reminders", "worker", "--jobs")
	product.workerFixture(t, "reminders", map[string]string{
		"import (": `import (
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"`,
		"&taskWorker{}":            "&taskWorker{pool: pool}",
		"type taskWorker struct {": "type taskWorker struct {\n\tpool *pgxpool.Pool",
		`return errors.New("define a replay-safe local task")`: deliverReminder,
	})
	checkWorker(t, os.WriteFile(string(product)+"/services/reminders/migrations/00002_delivery.sql", []byte(`-- +goose Up
CREATE TABLE app.delivered (operation text PRIMARY KEY);
GRANT INSERT ON app.delivered TO reminders_worker;
`), 0600))
	return product
}

func TestWorkerRecovery(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	product := remindersProduct(t)
	c := pgtest.Start(t)
	c.Provision(t, string(product), "reminders", "worker")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg := c.Config("reminders_worker")
	pool, err := postgres.NewWorkerPool(ctx, "reminders", cfg)
	checkWorker(t, err)
	defer pool.Close()
	ins, err := enqueue.NewInserter()
	checkWorker(t, err)
	schedule := func(operation string, due time.Time) int64 {
		t.Helper()
		var id int64
		checkWorker(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			inserted, err := ins.InsertTx(ctx, tx, reminder{operation}, &river.InsertOpts{ScheduledAt: due})
			if err == nil {
				id = inserted.Job.ID
			}
			return err
		}))
		return id
	}
	scheduled := schedule("scheduled", time.Now().Add(5*time.Second))
	db, err := pgx.Connect(ctx, c.AdminDSN("reminders"))
	checkWorker(t, err)
	defer db.Close(ctx)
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
		deadline := time.Now().Add(30 * time.Second)
		for {
			var ok bool
			checkWorker(t, db.QueryRow(ctx, sql, args...).Scan(&ok))
			if ok {
				return
			}
			if time.Now().After(deadline) {
				record("timeout")
				t.Fatalf("state did not converge: %s", sql)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	await(`SELECT state='scheduled' AND scheduled_at>now() AND kind='reminders_task_v1' FROM app.river_job WHERE id=$1`, scheduled)
	record("before relay enrollment")

	product.command(t, "", "just", "add-worker", "reminders", "relay", "--preview", "--outbox")
	product.command(t, "", "just", "add-worker", "reminders", "relay", "--outbox")
	data, err := os.ReadFile("../compatibility/jobs/publish_event_v1.json")
	checkWorker(t, err)
	var pub outbox.PublishEventV1
	checkWorker(t, json.Unmarshal(data, &pub))
	var publication int64
	checkWorker(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		publication, err = outbox.Enqueue(ctx, tx, ins, pub)
		return err
	}))
	product.workerFixture(t, "relay", map[string]string{
		`return errors.New("check destination, subject and binding against the local publication record")`: fmt.Sprintf(`
if id != %d || pub.Binding() != %#v {
	return outbox.ErrInvalid
}
if os.Getenv("HOLD_PUBLICATION") == "1" {
	<-ctx.Done()
	return ctx.Err()
}
return nil`, publication, pub.Binding()),
	})
	bin := t.TempDir()
	product.command(t, "", "go", "build", "-mod=readonly", "-o", bin+"/", "./services/reminders/cmd/...")
	b := broker.Start(t)
	for _, name := range []string{"reminders", "relay"} {
		config := map[string]any{"Profile": "local", "Postgres": cfg}
		if name == "relay" {
			config["JetStream"] = b.Config(broker.Publisher)
		}
		raw, err := json.Marshal(config)
		checkWorker(t, err)
		checkWorker(t, os.WriteFile(bin+"/"+name+".json", raw, 0600))
	}
	command := func(ctx context.Context, name string) *exec.Cmd {
		path := bin + "/" + name
		cmd := exec.CommandContext(ctx, path, "-f", path+".json")
		cmd.Dir, cmd.Env = bin, []string{}
		return cmd
	}
	start := func(name string, env ...string) *exec.Cmd {
		t.Helper()
		cmd := command(ctx, name)
		cmd.Env = append(cmd.Env, env...)
		cmd.Stderr = os.Stderr
		checkWorker(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		return cmd
	}
	killClaimant := func(cmd *exec.Cmd, ids ...int64) {
		t.Helper()
		await(`SELECT count(*)=$2 FROM app.river_job
			WHERE id=ANY($1) AND state='running' AND attempt=1 AND max_attempts>1 AND EXISTS (
				SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[1]
			)`, ids, len(ids))
		record("before killing " + filepath.Base(cmd.Path) + " leader")
		checkWorker(t, cmd.Process.Kill())
		if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("claimant survived: %v", err)
		}
		aged, err := db.Exec(ctx, `UPDATE app.river_job SET attempted_at=now()-interval '2 minutes'
			WHERE id=ANY($1) AND state='running' AND attempt=1`, ids)
		checkWorker(t, err)
		if aged.RowsAffected() != int64(len(ids)) {
			t.Fatal("expected an unfinished claim after SIGKILL")
		}
	}
	stop := func(cmd *exec.Cmd) {
		t.Helper()
		checkWorker(t, cmd.Process.Signal(os.Interrupt))
		checkWorker(t, cmd.Wait())
	}

	killClaimant(start("relay", "HOLD_PUBLICATION=1"), publication)
	b.Stop(t)
	first := start("reminders")
	await(`SELECT state='completed' AND attempt=1 AND EXISTS(SELECT FROM app.delivered WHERE operation='scheduled')
		FROM app.river_job WHERE id=$1`, scheduled)
	await(`SELECT state='available' AND attempt=1 AND args=$2 AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id<>attempted_by[1]
		) FROM app.river_job WHERE id=$1`, publication, pub)
	record("cold start without NATS")

	interrupted := []int64{schedule("first", time.Time{}), schedule("second", time.Time{})}
	await(`SELECT count(*)=2 FROM app.river_job WHERE id=ANY($1) AND state='running'`, interrupted)
	second := start("reminders")
	peer := schedule("peer", time.Time{})
	await(`SELECT state='completed' AND attempt=1 AND EXISTS (
		SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id<>attempted_by[1]
	) FROM app.river_job WHERE id=$1`, peer)
	killClaimant(first, interrupted...)
	await(`SELECT count(*)=2 FROM app.river_job
		WHERE id=ANY($1) AND state='completed' AND attempt=2 AND attempted_by[1]<>attempted_by[2]
		AND attempted_by[2]=(SELECT attempted_by[1] FROM app.river_job WHERE id=$2)
		AND EXISTS (SELECT FROM app.river_leader WHERE expires_at>now() AND leader_id=attempted_by[2])
		AND EXISTS (SELECT FROM app.delivered WHERE operation=args->>'operation')`, interrupted, peer)
	await(`SELECT state='available' AND attempt=1 AND args=$2 FROM app.river_job WHERE id=$1`, publication, pub)
	record("replacement leader without NATS")
	stop(second)

	b.Restart(t)
	relay := start("relay")
	await(`SELECT state='completed' AND attempt=2 AND args=$2 AND metadata->'publication'->>'stream'='ORDERS'
		FROM app.river_job WHERE id=$1`, publication, pub)
	stop(relay)
	observer, err := jetstream.Open(ctx, b.Config(broker.Recovery))
	checkWorker(t, err)
	defer observer.Conn.Close()
	evidence, err := repair.Inspect(ctx, observer.JS, pub)
	checkWorker(t, err)
	if evidence.Accepted != 1 || evidence.Last != 1 {
		t.Fatalf("expected one original publication, accepted %d, last %d", evidence.Accepted, evidence.Last)
	}
	await(`SELECT count(*)=5 AND bool_and(state='completed')
		AND (SELECT count(*)=4 FROM app.delivered)
		AND EXISTS (SELECT FROM app.river_job WHERE id=$1 AND (metadata->'publication'->>'sequence')::bigint=$2)
		FROM app.river_job`, publication, evidence.Accepted)
	record("JetStream confirmed original event")

	_, err = db.Exec(ctx, `INSERT INTO app.river_job(kind,queue,args,state,attempt,max_attempts,attempted_at)
		VALUES ('unrecognized_v2','other','{}','running',1,5,now()-interval '2 minutes')`)
	checkWorker(t, err)
	for _, name := range []string{"reminders", "relay"} {
		refused, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := command(refused, name).Run()
		cancel()
		if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 {
			t.Fatalf("%s accepted unsupported work or failed unexpectedly: %v", name, err)
		}
		await(`SELECT state='running' AND attempt=1 AND NOT EXISTS (SELECT FROM app.river_leader)
			FROM app.river_job WHERE kind='unrecognized_v2'`)
		record(name + " refused unknown kind")
	}
}
