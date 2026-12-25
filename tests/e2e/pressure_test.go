//go:build integration

package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/google/renameio/v2"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
)

type pressureReport struct {
	Reason                                                  string
	Limit, Rejected, ProbeErrors                            int
	Pending, Completed, Scheduled, Overdue                  int
	Sessions, WorkerSessions, ProjectedConnections          int
	OldestMS, AllocatedBytes, LSNBytes, FreeBytes, WALBytes int64
	WALAlerts                                               int64
	ObservedAt                                              time.Time
}

func storageObserver(t *testing.T, container string) func() int64 {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "docker", "exec", "-i", container, "sh", "-ec",
		`while read -r line; do df -Pk "$PGDATA" "$PGDATA/pg_wal"; done`)
	input, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	t.Cleanup(func() {
		input.Close()
		cmd.Wait()
	})
	rows := bufio.NewScanner(out)
	return func() int64 {
		t.Helper()
		_, err := input.Write([]byte("sample\n"))
		check(t, err)
		if !rows.Scan() || !strings.HasPrefix(rows.Text(), "Filesystem") {
			t.Fatal("expected data and WAL filesystems")
		}
		var free int64
		for i := range 2 {
			if !rows.Scan() {
				check(t, rows.Err())
				t.Fatal("missing filesystem statistics")
			}
			fields := strings.Fields(rows.Text())
			if len(fields) < 6 {
				t.Fatal("malformed filesystem statistics")
			}
			kb, err := strconv.ParseInt(fields[3], 10, 64)
			check(t, err)
			if i == 0 || free > kb*1024 {
				free = kb * 1024
			}
		}
		check(t, rows.Err())
		return free
	}
}

func TestMessagingPressure(t *testing.T) {
	l := newLab(t)
	neighbor := l.startStandalone(t)
	ctx := t.Context()
	admin := l.admin(t, "orders")
	client, err := jetstream.Open(ctx, l.broker.Config(broker.Provisioner))
	check(t, err)
	defer client.Conn.Close()
	stream, err := client.JS.Stream(ctx, "ORDERS")
	check(t, err)
	normal := stream.CachedInfo().Config
	small := normal
	small.MaxMsgs = 1
	_, err = client.JS.UpdateStream(ctx, small)
	check(t, err)

	probe := t.TempDir() + "/capacity.json"
	measureFree := storageObserver(t, l.pg.Container)
	initialFree := measureFree()
	var sampled time.Time
	var free, wal, segment int64
	refresh := func() {
		t.Helper()
		sampled = time.Now().UTC()
		free = measureFree()
		check(t, admin.QueryRow(ctx, `SELECT sum(size)::bigint, pg_size_bytes(current_setting('wal_segment_size')) FROM pg_ls_waldir()`).Scan(&wal, &segment))
		data, err := json.Marshal(map[string]any{"ObservedAt": sampled, "FreeBytes": free, "WALBytes": wal})
		check(t, err)
		check(t, renameio.WriteFile(probe, data, 0o600, renameio.WithTempDir(filepath.Dir(probe))))
	}
	refresh()
	interval := max(int64(250), 2*time.Since(sampled).Milliseconds())
	fresh := time.Duration(interval*8) * time.Millisecond
	const backlog = 4
	cfg := l.pg.Config("orders_app")
	cfg.MaxConns = 4
	var paths, addrs [2]string
	var replicas [2]*process
	for i := range paths {
		paths[i] = t.TempDir() + "/status.json"
		settings := config(t, map[string]any{
			"ProbeFile": probe, "StatusFile": paths[i], "IntervalMS": interval,
			"FreshMS": fresh.Milliseconds(), "MaxAgeMS": int64(60000),
			"ReserveBytes": initialFree / 4, "MarginBytes": initialFree / 16,
			"WALMarginBytes": segment, "MaxWALBytes": wal + 16*segment,
			"CloseBacklog": backlog, "ReopenBacklog": 1,
			"Replicas": len(paths), "OtherConnections": 2*(int(l.pg.Config("orders_worker").MaxConns)+1) + 1, "ReserveConnections": 3,
		})
		addrs[i], replicas[i] = l.startOrders(t, cfg, map[string]string{"ORDERS_PRESSURE_CONFIG": settings})
	}
	feed := true
	state := func(i int) pressureReport {
		t.Helper()
		if feed && time.Since(sampled) >= fresh/2 {
			refresh()
		}
		var s pressureReport
		data, err := os.ReadFile(paths[i])
		if !errors.Is(err, fs.ErrNotExist) {
			check(t, err)
			check(t, json.Unmarshal(data, &s))
		}
		return s
	}
	wait := func(i int, reason string) pressureReport {
		t.Helper()
		var s pressureReport
		await(t, "pressure "+reason, func() bool {
			s = state(i)
			return s.Reason == reason
		})
		return s
	}
	for i := range addrs {
		s := wait(i, "open")
		if s.ProjectedConnections != 32 || s.FreeBytes <= 0 || s.WALBytes <= 0 {
			t.Fatalf("missing overlap or storage evidence %+v", s)
		}
	}
	key := uuid.New().String()
	first := request(ctx, addrs[0], key, draftBody)
	first.expect(t, 201, "draftId")
	relay := l.startRelay(t, nil)
	await(t, "seed published", func() bool {
		s := state(0)
		return s.Completed == 1 && s.Pending == 0 && s.WorkerSessions > 0
	})
	relay.stop(t)

	pressure := func(phase string, blocked bool) {
		t.Helper()
		calls, err := os.ReadFile(l.calls)
		check(t, err)
		began := time.Now()
		refusals := 0
		for i := range 8 {
			var replay, nearby, rejected reply
			var group sync.WaitGroup
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			group.Go(func() { replay = request(ctx, addrs[i%2], key, draftBody) })
			group.Go(func() { nearby = standalone(ctx, neighbor) })
			if blocked {
				group.Go(func() { rejected = request(ctx, addrs[(i+1)%2], uuid.New().String(), draftBody) })
			}
			group.Wait()
			cancel()
			replay.expect(t, 201, first.body)
			nearby.expect(t, 200, `"result":10`)
			if blocked {
				rejected.expect(t, 503, "dependency_unavailable")
				refusals++
			}
		}
		after, err := os.ReadFile(l.calls)
		check(t, err)
		if !bytes.Equal(after, calls) {
			t.Fatal("pressure invoked Catalog")
		}
		t.Logf("%s: 8 exact replays, 8 useful neighbor replies, %d refusals in %s", phase, refusals, time.Since(began))
	}

	feed = false
	for i := range addrs {
		s := wait(i, "stale")
		if s.Limit != 0 || s.ProbeErrors == 0 {
			t.Fatal("stale capacity without an alert")
		}
	}
	pressure("probe lost", true)
	feed = true
	refresh()
	if saved := wait(0, "recovering"); saved.Limit != 1 {
		t.Fatalf("expected one recovering slot, got %+v", saved)
	}
	wait(0, "open")
	feed = false
	refresh()
	await(t, "fresh storage before WAL", func() bool { return state(0).ObservedAt.Equal(sampled) })
	before := state(0)
	if before.FreeBytes != free || before.WALBytes != wal {
		t.Fatal("status differs from the observed disk and WAL sample")
	}
	_, err = admin.Exec(ctx, `CREATE TABLE public.pressure_growth (id integer);
		SELECT pg_switch_wal(); INSERT INTO public.pressure_growth VALUES (1);
		SELECT pg_switch_wal(); INSERT INTO public.pressure_growth VALUES (2);
		SELECT pg_switch_wal()`)
	check(t, err)
	await(t, "WAL alert", func() bool { return state(0).WALAlerts > before.WALAlerts })
	burst := state(0)
	if burst.Limit != 0 || burst.ProbeErrors != before.ProbeErrors || burst.LSNBytes-before.LSNBytes < segment || burst.AllocatedBytes != before.AllocatedBytes || burst.Pending != 0 {
		t.Fatalf("expected independent WAL pressure, got %+v", burst)
	}
	request(ctx, addrs[0], uuid.New().String(), draftBody).expect(t, 503, "dependency_unavailable")
	feed = true
	refresh()
	for i := range addrs {
		wait(i, "open")
	}
	for i := range backlog {
		request(ctx, addrs[i%2], uuid.New().String(), draftBody).expect(t, 201, "draftId")
		await(t, "new obligation sampled", func() bool { return state(i%2).Pending == i+1 })
	}
	shut := wait(0, "backlog")
	wait(1, "backlog")
	if shut.Scheduled != backlog+1 || shut.Overdue != 0 || shut.OldestMS <= 0 {
		t.Fatalf("future work confused with stalled publications %+v", shut)
	}
	runner := l.startRelay(t, nil)
	await(t, "unconfirmed publication left in River", func() bool {
		runner.running(t)
		var blocked bool
		check(t, admin.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.river_job
			WHERE queue='publish' AND state IN ('available', 'retryable')
			  AND attempt>0 AND cardinality(errors)>0)`).Scan(&blocked))
		return blocked
	})
	info, err := stream.Info(ctx)
	check(t, err)
	if info.State.Msgs != 1 || info.State.FirstSeq != 1 {
		t.Fatal("full stream replaced the original message")
	}
	pressure("stream full", true)
	started := time.Now()
	_, err = client.JS.UpdateStream(ctx, normal)
	check(t, err)
	pressure("draining", false)
	await(t, "queue draining into the first live slot", func() bool {
		live := state(0)
		return live.Reason == "recovering" && live.Limit == 1
	})
	request(ctx, addrs[0], uuid.New().String(), draftBody).expect(t, 201, "draftId")
	var drained pressureReport
	await(t, "useful completions after recovery", func() bool {
		drained = state(0)
		return drained.Reason == "open" && drained.Completed == backlog+2 && drained.Pending == 0
	})
	if drained.Rejected == 0 || drained.OldestMS >= shut.OldestMS || drained.AllocatedBytes < shut.AllocatedBytes {
		t.Fatalf("incomplete recovery evidence %+v => %+v", shut, drained)
	}
	var drafts, receipts, confirmed int
	check(t, l.admin(t, "orders").QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.order_draft), (SELECT count(*) FROM app.draft_request),
		count(DISTINCT r.event_id) FROM app.draft_request r JOIN app.river_job j
		ON j.id = r.publication_job_id AND j.state = 'completed' AND j.metadata->'publication'->>'stream' = 'ORDERS'`).Scan(&drafts, &receipts, &confirmed))
	info, err = stream.Info(ctx)
	check(t, err)
	if drafts != backlog+2 || receipts != drafts || confirmed != drafts || info.State.Msgs != uint64(confirmed) {
		t.Fatalf("durable drafts=%d receipts=%d confirmed=%d stream=%d", drafts, receipts, confirmed, info.State.Msgs)
	}
	seconds := time.Since(started).Seconds()
	t.Logf("interval=%dms segment=%d WAL burst=%d free=%d sessions=%d oldest=%dms -> %dms allocated=%d -> %d useful rate=%.2f/s live=%.2f/s spare=%.2f/s",
		interval, segment, burst.LSNBytes-before.LSNBytes, shut.FreeBytes, drained.Sessions,
		shut.OldestMS, drained.OldestMS, shut.AllocatedBytes, drained.AllocatedBytes, (backlog+1)/seconds, 1/seconds, backlog/seconds)
	runner.stop(t)
	scan := l.start(t, "audit-reconcile", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Recovery),
		"-init", "-start", "1", "-window", "5m")
	check(t, scan.wait(t))
	var pending, through int
	var completed, earliest time.Time
	check(t, l.admin(t, "audit").QueryRow(ctx, `SELECT cardinality(pending_sequences), through_sequence,
		completed_at, earliest_deadline FROM app.inbox_subscription WHERE logical_consumer=$1 AND stream_generation='g1'`,
		auditName).Scan(&pending, &through, &completed, &earliest))
	if pending != confirmed || through != confirmed || !earliest.After(completed) {
		t.Fatal("empty producer queue concealed unresolved subscriber work")
	}
	t.Logf("Audit pending=%d coverage=%d remaining retention=%s", pending, through, earliest.Sub(completed))

	refresh()
	await(t, "fresh capacity after reconciliation", func() bool {
		s := state(0)
		return s.Reason == "open" && s.ObservedAt.Equal(sampled)
	})
	t.Run("diagnostic_write_failure", func(t *testing.T) {
		check(t, os.Rename(filepath.Dir(paths[0]), filepath.Join(t.TempDir(), "offline")))
		replicas[0].await(t, "pressure_status_unavailable")
		id := uuid.New().String()
		saved := request(t.Context(), addrs[0], id, draftBody)
		saved.expect(t, 201, "draftId")
		assertSQL(t, l.admin(t, "orders"), `SELECT count(*)=1 FROM app.draft_request r
			JOIN app.river_job j ON j.id=r.publication_job_id
			WHERE r.idempotency_key=$1 AND r.response=$2::jsonb AND j.state='available'`, id, saved.body)
	})
}
