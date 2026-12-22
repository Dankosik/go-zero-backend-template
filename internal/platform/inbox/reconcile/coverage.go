package reconcile

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/inbox/consume"
)

type coverage struct {
	start   uint64
	through uint64
	pending []int64
	passes  int64
}

func (s Subscription) coverage(ctx context.Context, pool *pgxpool.Pool, created int64) (coverage, error) {
	var prior coverage
	var registered int64
	err := pool.QueryRow(ctx, `SELECT source_created_ns,start_sequence,through_sequence,pending_sequences,pass_count
		FROM app.inbox_subscription WHERE logical_consumer=$1 AND stream_generation=$2
		AND stream=$3 AND subject_filter=$4 AND durable=$5`, s.LogicalConsumer, s.Generation, s.Stream, s.Filter, s.Durable).
		Scan(&registered, &prior.start, &prior.through, &prior.pending, &prior.passes)
	if errors.Is(err, pgx.ErrNoRows) {
		return coverage{}, ErrSubscription
	}
	if err != nil {
		return coverage{}, err
	}
	if registered != created {
		return coverage{}, ErrGeneration
	}
	return prior, nil
}

func (p *scan) complete(ctx context.Context, prior coverage, final *js.StreamInfo, began time.Time) error {
	state := final.State
	from := max(prior.start, prior.through+1)
	end := max(from, min(p.report.ThroughSequence+1, state.FirstSeq))
	for _, seq := range prior.pending {
		if seq < 0 || !p.seen(uint64(seq)) {
			p.unverified = append(p.unverified, seq)
		}
	}
	for _, seq := range state.Deleted {
		if _, ok := p.pending[seq]; ok {
			delete(p.pending, seq)
		} else if seq < from || seq > p.report.ThroughSequence {
			continue
		}
		if seq > math.MaxInt64 {
			return ErrSubscription
		}
		p.unverified = append(p.unverified, int64(seq))
	}
	verified := make([]int64, 0, len(p.verified))
	for seq := range p.verified {
		if seq > math.MaxInt64 {
			return ErrSubscription
		}
		verified = append(verified, int64(seq))
	}
	var earliest time.Time
	pending := make([]int64, 0, len(p.pending))
	for seq, storedAt := range p.pending {
		if seq > math.MaxInt64 {
			return ErrSubscription
		}
		if seq < state.FirstSeq {
			p.unverified = append(p.unverified, int64(seq))
			continue
		}
		pending = append(pending, int64(seq))
		if earliest.IsZero() || storedAt.Before(earliest) {
			earliest = storedAt
		}
	}
	slices.Sort(pending)
	if !earliest.IsZero() {
		deadline := earliest.Add(final.Config.MaxAge)
		p.report.EarliestDeadline = &deadline
	}
	p.report.Pending = len(pending)
	return inbox.Transact(ctx, p.pool, func(tx pgx.Tx) error {
		p.report.DurationMS = time.Since(began).Milliseconds()
		err := tx.QueryRow(ctx, `UPDATE app.inbox_subscription
			SET through_sequence=$4,pending_sequences=$5,earliest_deadline=$6,completed_at=clock_timestamp(),
				duration_ms=$7,pass_count=pass_count+1
			WHERE logical_consumer=$1 AND stream_generation=$2 AND pass_count=$3 RETURNING completed_at`,
			p.LogicalConsumer, p.Generation, prior.passes, p.report.ThroughSequence, pending, p.report.EarliestDeadline, p.report.DurationMS).
			Scan(&p.report.CompletedAt)
		if err != nil {
			return err
		}
		if from < end || len(p.unverified) > 0 {
			_, err := tx.Exec(ctx, recordGaps, p.LogicalConsumer, p.Generation, p.Stream, from, end, p.unverified, verified)
			if err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, `SELECT count(*),min(detected_at) FROM app.inbox_reconcile_gaps
			WHERE logical_consumer=$1 AND state='open'`, p.LogicalConsumer).Scan(&p.report.OpenRanges, &p.report.OldestOpenAt)
	})
}

const recordGaps = `WITH candidates(span) AS (
	SELECT int8range($4,$5)
	UNION ALL SELECT int8range(seq,seq,'[]') FROM unnest($6::bigint[]) AS seq
), suspect AS (
	SELECT range_agg(span) AS spans FROM candidates
), covered(seq) AS (
	SELECT unnest($7::bigint[])
	UNION ALL SELECT stream_sequence FROM app.inbox
		WHERE logical_consumer=$1 AND stream_generation=$2 AND stream=$3
	UNION ALL SELECT stream_sequence FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation=$2 AND stream=$3
), gaps AS (
	SELECT spans - coalesce(
		(SELECT range_agg(int8range(seq,seq,'[]')) FROM covered
			WHERE seq >= lower(spans) AND seq < upper(spans) AND spans @> seq),
		'{}'::int8multirange) AS spans
	FROM suspect
)
INSERT INTO app.inbox_reconcile_gaps
	(logical_consumer,stream_generation,from_sequence,to_sequence,reason)
SELECT $1,$2,lower(r),upper(r)-1,'source_unavailable'
FROM gaps CROSS JOIN LATERAL unnest(spans) AS r
ON CONFLICT DO NOTHING`
