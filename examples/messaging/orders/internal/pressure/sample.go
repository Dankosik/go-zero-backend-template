package pressure

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/google/renameio/v2"
	"github.com/jackc/pgx/v5/pgxpool"
)

type storage struct {
	ObservedAt          time.Time
	FreeBytes, WALBytes int64
}

type sample struct {
	storage
	SampledAt                                   time.Time
	LSNBytes, AllocatedBytes, PendingBytes      int64
	Sessions, WorkerSessions, UsableConnections int
	Pending, Completed, Scheduled, Overdue      int
	OldestMS, OverdueMS                         int64
}

func (s sample) fresh(now time.Time, ms int64) bool {
	return !s.ObservedAt.After(now) && now.Sub(s.ObservedAt).Milliseconds() < ms &&
		!s.SampledAt.After(now) && now.Sub(s.SampledAt).Milliseconds() < ms
}

func read(path string, value any) bool {
	data, err := os.ReadFile(path) //nolint:gosec // G703: path comes from operator config or ORDERS_PRESSURE_CONFIG
	return err == nil && json.Unmarshal(data, value, json.RejectUnknownMembers(true)) == nil
}

func (g *Gate) watch(ctx context.Context, pool *pgxpool.Pool) {
	defer close(g.done)
	defer pool.Close()
	p := g.policy
	interval := time.Duration(p.IntervalMS) * time.Millisecond
	timer := time.NewTimer(0)
	defer timer.Stop()
	var previous string
	var outputFailed bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s, fault := sampleStore(ctx, pool, p)
			state := g.observe(time.Now(), s, fault)
			if previous != state.Reason {
				if state.Limit == 0 && state.Reason != "stopped" {
					slog.ErrorContext(ctx, "orders_pressure", slog.String("reason", state.Reason))
				} else {
					slog.InfoContext(ctx, "orders_pressure", slog.String("reason", state.Reason))
				}
				previous = state.Reason
			}
			failed := p.StatusFile != "" && !writeStatus(p.StatusFile, state)
			if failed && !outputFailed {
				slog.ErrorContext(ctx, "pressure_status_unavailable")
			}
			outputFailed = failed
			timer.Reset(interval)
		}
	}
}

func writeStatus(path string, s status) bool {
	file, err := renameio.NewPendingFile(path, renameio.WithTempDir(filepath.Dir(path)))
	if err != nil {
		return false
	}
	defer func() { _ = file.Cleanup() }()
	return json.MarshalWrite(file, s) == nil && file.CloseAtomicallyReplace() == nil
}

func sampleStore(ctx context.Context, pool *pgxpool.Pool, p policy) (sample, string) {
	s := sample{SampledAt: time.Now().UTC()}
	valid := read(p.ProbeFile, &s.storage) && s.FreeBytes >= 0 && s.WALBytes > 0
	query, cancel := context.WithTimeout(ctx, time.Duration(p.FreshMS)*time.Millisecond)
	defer cancel()
	err := pool.QueryRow(query, `WITH jobs AS (
		SELECT j.created_at, j.scheduled_at, j.state, j.kind = 'publish_event_v1' AS publication,
			pg_column_size(j) AS bytes,
			j.state <> 'completed' AND NOT EXISTS (
				SELECT FROM app.publication_repair r WHERE r.job_id = j.id AND r.action = 'dispose'
			) AS unresolved
		FROM app.river_job j
	), sessions AS (
		SELECT count(*) AS total, count(*) FILTER (WHERE usename = 'orders_worker') AS workers
		FROM pg_stat_activity WHERE datname IS NOT NULL
	)
	SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint, pg_total_relation_size('app.river_job'),
		COALESCE(sum(bytes) FILTER (WHERE unresolved), 0),
		(SELECT total FROM sessions), (SELECT workers FROM sessions),
		current_setting('max_connections')::int - current_setting('reserved_connections')::int - current_setting('superuser_reserved_connections')::int,
		count(*) FILTER (WHERE publication AND unresolved),
		count(*) FILTER (WHERE publication AND state = 'completed'),
		count(*) FILTER (WHERE NOT publication AND unresolved AND scheduled_at > now()),
		count(*) FILTER (WHERE NOT publication AND unresolved AND scheduled_at <= now()),
		COALESCE((extract(epoch FROM now() - min(created_at) FILTER (WHERE publication AND unresolved))*1000)::bigint, 0),
		COALESCE((extract(epoch FROM now() - min(scheduled_at) FILTER (WHERE NOT publication AND unresolved AND scheduled_at <= now()))*1000)::bigint, 0)
	FROM jobs`).Scan(&s.LSNBytes, &s.AllocatedBytes, &s.PendingBytes,
		&s.Sessions, &s.WorkerSessions, &s.UsableConnections,
		&s.Pending, &s.Completed, &s.Scheduled, &s.Overdue, &s.OldestMS, &s.OverdueMS)
	if err != nil {
		return s, "database"
	}
	if !valid {
		return s, "probe"
	}
	return s, ""
}
