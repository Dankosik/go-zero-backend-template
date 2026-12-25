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
	"github.com/jackc/pgx/v5"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
)

const pressureBacklog = 4

type pressureReport struct {
	Reason                                                  string
	Limit, Rejected, ProbeErrors                            int
	Pending, Completed, Scheduled, Overdue                  int
	Sessions, WorkerSessions, ProjectedConnections          int
	OldestMS, AllocatedBytes, LSNBytes, FreeBytes, WALBytes int64
	WALAlerts                                               int64
	ObservedAt                                              time.Time
}

type pressureLab struct {
	*lab
	admin       *pgx.Conn
	client      *jetstream.Client
	stream      natsjs.Stream
	normalCfg   natsjs.StreamConfig
	neighbor    string
	probePath   string
	measureFree func() int64
	sampled     time.Time
	free        int64
	wal         int64
	segment     int64
	interval    int64
	fresh       time.Duration
	paths       [2]string
	addrs       [2]string
	replicas    [2]*process
	feed        bool
	seedKey     string
	seedBody    string
}

func storageObserver(t *testing.T, container string) func() int64 {
	t.Helper()
	cmdCtx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(cmdCtx, "docker", "exec", "-i", container, "sh", "-ec",
		`while read -r line; do df -Pk "$PGDATA" "$PGDATA/pg_wal"; done`)
	input, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	t.Cleanup(func() {
		_ = input.Close()
		cancel()
		_ = cmd.Wait()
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

func newPressureLab(t *testing.T) *pressureLab {
	t.Helper()
	l := newLab(t)
	ctx := t.Context()
	p := &pressureLab{
		lab:         l,
		neighbor:    l.startStandalone(t),
		admin:       l.admin(t, "orders"),
		client:      l.connect(t, broker.Provisioner),
		probePath:   t.TempDir() + "/capacity.json",
		measureFree: storageObserver(t, l.pg.Container),
		feed:        true,
	}
	stream, err := p.client.JS.Stream(ctx, "ORDERS")
	check(t, err)
	p.stream = stream
	p.normalCfg = stream.CachedInfo().Config
	small := p.normalCfg
	small.MaxMsgs = 1
	_, err = p.client.JS.UpdateStream(ctx, small)
	check(t, err)

	initialFree := p.measureFree()
	p.refresh(t)
	p.interval = max(int64(250), 2*time.Since(p.sampled).Milliseconds())
	p.fresh = time.Duration(p.interval*8) * time.Millisecond

	cfg := l.pg.Config("orders_app")
	cfg.MaxConns = 4
	for i := range p.paths {
		p.paths[i] = t.TempDir() + "/status.json"
		settings := config(t, map[string]any{
			"ProbeFile": p.probePath, "StatusFile": p.paths[i], "IntervalMS": p.interval,
			"FreshMS": p.fresh.Milliseconds(), "MaxAgeMS": int64(60000),
			"ReserveBytes": initialFree / 4, "MarginBytes": initialFree / 16,
			"WALMarginBytes": p.segment, "MaxWALBytes": p.wal + 16*p.segment,
			"CloseBacklog": pressureBacklog, "ReopenBacklog": 1,
			"Replicas": len(p.paths), "OtherConnections": 2*(int(l.pg.Config("orders_worker").MaxConns)+1) + 1, "ReserveConnections": 3,
		})
		p.addrs[i], p.replicas[i] = l.startOrders(t, cfg, map[string]string{"ORDERS_PRESSURE_CONFIG": settings})
	}
	for i := range p.addrs {
		s := p.waitReason(t, i, "open")
		if s.ProjectedConnections != 32 || s.FreeBytes <= 0 || s.WALBytes <= 0 {
			t.Fatalf("missing overlap or storage evidence %+v", s)
		}
	}

	p.seedKey = uuid.New().String()
	first := request(ctx, p.addrs[0], p.seedKey, draftBody)
	first.expect(t, 201, "draftId")
	p.seedBody = first.body
	relay := l.startRelay(t, nil)
	await(t, "seed published", func() bool {
		s := p.state(t, 0)
		return s.Completed == 1 && s.Pending == 0 && s.WorkerSessions > 0
	})
	relay.stop(t)
	return p
}

func (p *pressureLab) refresh(t *testing.T) {
	t.Helper()
	p.sampled = time.Now().UTC()
	p.free = p.measureFree()
	check(t, p.admin.QueryRow(t.Context(), `SELECT sum(size)::bigint, pg_size_bytes(current_setting('wal_segment_size')) FROM pg_ls_waldir()`).Scan(&p.wal, &p.segment))
	data, err := json.Marshal(map[string]any{"ObservedAt": p.sampled, "FreeBytes": p.free, "WALBytes": p.wal})
	check(t, err)
	check(t, renameio.WriteFile(p.probePath, data, 0o600, renameio.WithTempDir(filepath.Dir(p.probePath))))
}

func (p *pressureLab) state(t *testing.T, replica int) pressureReport {
	t.Helper()
	if p.feed && time.Since(p.sampled) >= p.fresh/2 {
		p.refresh(t)
	}
	var s pressureReport
	data, err := os.ReadFile(p.paths[replica])
	if !errors.Is(err, fs.ErrNotExist) {
		check(t, err)
		check(t, json.Unmarshal(data, &s))
	}
	return s
}

func (p *pressureLab) waitReason(t *testing.T, replica int, reason string) pressureReport {
	t.Helper()
	var s pressureReport
	await(t, "pressure "+reason, func() bool {
		s = p.state(t, replica)
		return s.Reason == reason
	})
	return s
}

func (p *pressureLab) assertUnderPressure(t *testing.T, phase string, blocked bool) {
	t.Helper()
	calls, err := os.ReadFile(p.calls)
	check(t, err)
	began := time.Now()
	refusals := 0
	for i := range 8 {
		var replay, nearby, rejected reply
		var group sync.WaitGroup
		reqCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		group.Go(func() { replay = request(reqCtx, p.addrs[i%2], p.seedKey, draftBody) })
		group.Go(func() { nearby = standalone(reqCtx, p.neighbor) })
		if blocked {
			group.Go(func() { rejected = request(reqCtx, p.addrs[(i+1)%2], uuid.New().String(), draftBody) })
		}
		group.Wait()
		cancel()
		replay.expect(t, 201, p.seedBody)
		nearby.expect(t, 200, `"result":10`)
		if blocked {
			rejected.expect(t, 503, "dependency_unavailable")
			refusals++
		}
	}
	after, err := os.ReadFile(p.calls)
	check(t, err)
	if !bytes.Equal(after, calls) {
		t.Fatal("pressure invoked Catalog")
	}
	t.Logf("%s: 8 exact replays, 8 useful neighbor replies, %d refusals in %s", phase, refusals, time.Since(began))
}

func (p *pressureLab) verifyStaleProbe(t *testing.T) {
	t.Helper()
	p.feed = false
	for i := range p.addrs {
		s := p.waitReason(t, i, "stale")
		if s.Limit != 0 || s.ProbeErrors == 0 {
			t.Fatal("stale capacity without an alert")
		}
	}
	p.assertUnderPressure(t, "probe lost", true)
	p.feed = true
	p.refresh(t)
	if saved := p.waitReason(t, 0, "recovering"); saved.Limit != 1 {
		t.Fatalf("expected one recovering slot, got %+v", saved)
	}
	p.waitReason(t, 0, "open")
}

func (p *pressureLab) verifyWALPressure(t *testing.T) (before, burst pressureReport) {
	t.Helper()
	ctx := t.Context()
	p.feed = false
	p.refresh(t)
	await(t, "fresh storage before WAL", func() bool { return p.state(t, 0).ObservedAt.Equal(p.sampled) })
	before = p.state(t, 0)
	if before.FreeBytes != p.free || before.WALBytes != p.wal {
		t.Fatal("status differs from the observed disk and WAL sample")
	}
	_, err := p.admin.Exec(ctx, `CREATE TABLE public.pressure_growth (id integer);
		SELECT pg_switch_wal(); INSERT INTO public.pressure_growth VALUES (1);
		SELECT pg_switch_wal(); INSERT INTO public.pressure_growth VALUES (2);
		SELECT pg_switch_wal()`)
	check(t, err)
	await(t, "WAL alert", func() bool { return p.state(t, 0).WALAlerts > before.WALAlerts })
	burst = p.state(t, 0)
	if burst.Limit != 0 || burst.ProbeErrors != before.ProbeErrors || burst.LSNBytes-before.LSNBytes < p.segment || burst.AllocatedBytes != before.AllocatedBytes || burst.Pending != 0 {
		t.Fatalf("expected independent WAL pressure, got %+v", burst)
	}
	request(ctx, p.addrs[0], uuid.New().String(), draftBody).expect(t, 503, "dependency_unavailable")
	p.feed = true
	p.refresh(t)
	for i := range p.addrs {
		p.waitReason(t, i, "open")
	}
	return before, burst
}

func (p *pressureLab) verifyBacklogAndRecovery(t *testing.T, before, burst pressureReport) {
	t.Helper()
	ctx := t.Context()
	for i := range pressureBacklog {
		request(ctx, p.addrs[i%2], uuid.New().String(), draftBody).expect(t, 201, "draftId")
		await(t, "new obligation sampled", func() bool { return p.state(t, i%2).Pending == i+1 })
	}
	shut := p.waitReason(t, 0, "backlog")
	p.waitReason(t, 1, "backlog")
	if shut.Scheduled != pressureBacklog+1 || shut.Overdue != 0 || shut.OldestMS <= 0 {
		t.Fatalf("future work confused with stalled publications %+v", shut)
	}
	runner := p.startRelay(t, nil)
	await(t, "unconfirmed publication left in River", func() bool {
		runner.running(t)
		var blocked bool
		check(t, p.admin.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.river_job
			WHERE queue='publish' AND state IN ('available', 'retryable')
			  AND attempt>0 AND cardinality(errors)>0)`).Scan(&blocked))
		return blocked
	})
	info, err := p.stream.Info(ctx)
	check(t, err)
	if info.State.Msgs != 1 || info.State.FirstSeq != 1 {
		t.Fatal("full stream replaced the original message")
	}
	p.assertUnderPressure(t, "stream full", true)
	started := time.Now()
	_, err = p.client.JS.UpdateStream(ctx, p.normalCfg)
	check(t, err)
	p.assertUnderPressure(t, "draining", false)
	await(t, "queue draining into the first live slot", func() bool {
		live := p.state(t, 0)
		return live.Reason == "recovering" && live.Limit == 1
	})
	request(ctx, p.addrs[0], uuid.New().String(), draftBody).expect(t, 201, "draftId")
	var drained pressureReport
	await(t, "useful completions after recovery", func() bool {
		drained = p.state(t, 0)
		return drained.Reason == "open" && drained.Completed == pressureBacklog+2 && drained.Pending == 0
	})
	if drained.Rejected == 0 || drained.OldestMS >= shut.OldestMS || drained.AllocatedBytes < shut.AllocatedBytes {
		t.Fatalf("incomplete recovery evidence %+v => %+v", shut, drained)
	}
	var drafts, receipts, confirmed int
	check(t, p.admin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.order_draft), (SELECT count(*) FROM app.draft_request),
		count(DISTINCT r.event_id) FROM app.draft_request r JOIN app.river_job j
		ON j.id = r.publication_job_id AND j.state = 'completed' AND j.metadata->'publication'->>'stream' = 'ORDERS'`).Scan(&drafts, &receipts, &confirmed))
	info, err = p.stream.Info(ctx)
	check(t, err)
	if drafts != pressureBacklog+2 || receipts != drafts || confirmed != drafts || info.State.Msgs != uint64(confirmed) {
		t.Fatalf("durable drafts=%d receipts=%d confirmed=%d stream=%d", drafts, receipts, confirmed, info.State.Msgs)
	}
	seconds := time.Since(started).Seconds()
	t.Logf("interval=%dms segment=%d WAL burst=%d free=%d sessions=%d oldest=%dms -> %dms allocated=%d -> %d useful rate=%.2f/s live=%.2f/s spare=%.2f/s",
		p.interval, p.segment, burst.LSNBytes-before.LSNBytes, shut.FreeBytes, drained.Sessions,
		shut.OldestMS, drained.OldestMS, shut.AllocatedBytes, drained.AllocatedBytes, (pressureBacklog+1)/seconds, 1/seconds, pressureBacklog/seconds)
	runner.stop(t)
	scan := p.start(t, "audit-reconcile", nil, "-f", p.auditConfig(t, p.pg.Config("audit_worker"), broker.Recovery),
		"-init", "-start", "1", "-window", "5m")
	check(t, scan.wait(t))
	var pending, through int
	var completed, earliest time.Time
	check(t, p.lab.admin(t, "audit").QueryRow(ctx, `SELECT cardinality(pending_sequences), through_sequence,
		completed_at, earliest_deadline FROM app.inbox_subscription WHERE logical_consumer=$1 AND stream_generation='g1'`,
		auditName).Scan(&pending, &through, &completed, &earliest))
	if pending != confirmed || through != confirmed || !earliest.After(completed) {
		t.Fatal("empty producer queue concealed unresolved subscriber work")
	}
	t.Logf("Audit pending=%d coverage=%d remaining retention=%s", pending, through, earliest.Sub(completed))
}

func (p *pressureLab) verifyDiagnosticWriteFailure(t *testing.T) {
	t.Helper()
	p.refresh(t)
	await(t, "fresh capacity after reconciliation", func() bool {
		s := p.state(t, 0)
		return s.Reason == "open" && s.ObservedAt.Equal(p.sampled)
	})
	t.Run("diagnostic_write_failure", func(t *testing.T) {
		check(t, os.Rename(filepath.Dir(p.paths[0]), filepath.Join(t.TempDir(), "offline")))
		p.replicas[0].await(t, "pressure_status_unavailable")
		id := uuid.New().String()
		saved := request(t.Context(), p.addrs[0], id, draftBody)
		saved.expect(t, 201, "draftId")
		assertSQL(t, p.admin, `SELECT count(*)=1 FROM app.draft_request r
			JOIN app.river_job j ON j.id=r.publication_job_id
			WHERE r.idempotency_key=$1 AND r.response=$2::jsonb AND j.state='available'`, id, saved.body)
	})
}

func TestMessagingPressure(t *testing.T) {
	p := newPressureLab(t)
	p.verifyStaleProbe(t)
	before, burst := p.verifyWALPressure(t)
	p.verifyBacklogAndRecovery(t, before, burst)
	p.verifyDiagnosticWriteFailure(t)
}
