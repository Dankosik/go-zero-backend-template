package reconcile

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

var (
	ErrGeneration   = errors.New("unverified stream generation")
	ErrSubscription = errors.New("unverified subscription")
)

type Subscription struct {
	LogicalConsumer string
	Stream          string
	Generation      string
	Filter          string
	Durable         string
}

type Report struct {
	Generation           string     `json:"generation"`
	ThroughSequence      uint64     `json:"through_sequence"`
	CompletedAt          time.Time  `json:"completed_at"`
	DurationMS           int64      `json:"duration_ms"`
	AdvisoriesAvailable  bool       `json:"advisories_available"`
	Advisories           int        `json:"advisories"`
	UnverifiedAdvisories int        `json:"unverified_advisories"`
	Captured             int        `json:"captured"`
	Pending              int        `json:"pending"`
	EarliestDeadline     *time.Time `json:"earliest_deadline"`
	OpenRanges           int        `json:"open_ranges"`
	OldestOpenAt         *time.Time `json:"oldest_open_at"`
}

func (s Subscription) Register(ctx context.Context, pool *pgxpool.Pool, broker js.JetStream, start uint64, window time.Duration) error {
	if start == 0 || start >= math.MaxInt64 || !inbox.ValidSubscriptionName(s.LogicalConsumer) ||
		!inbox.ValidSubscriptionName(s.Generation) || !inbox.ValidSubscriptionName(s.Durable) ||
		s.Filter == "" || strings.ContainsAny(s.Filter+s.Durable, "*> \t\r\n") {
		return ErrSubscription
	}
	stream, err := broker.Stream(ctx, s.Stream)
	if err != nil {
		return err
	}
	info := stream.CachedInfo()
	if window < 0 || window >= info.Config.MaxAge {
		return ErrSubscription
	}
	created := info.Created.UnixNano()
	_, err = pool.Exec(ctx, `INSERT INTO app.inbox_subscription
		(logical_consumer,stream_generation,stream,source_created_ns,durable,subject_filter,start_sequence)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
		s.LogicalConsumer, s.Generation, s.Stream, created, s.Durable, s.Filter, start)
	if err != nil {
		return err
	}
	prior, err := s.coverage(ctx, pool, created)
	if err != nil {
		return err
	}
	if prior.start != start {
		return ErrSubscription
	}
	return nil
}

func (s Subscription) Scan(ctx context.Context, pool *pgxpool.Pool, broker js.JetStream, window time.Duration) (Report, error) {
	began := time.Now()
	stream, err := broker.Stream(ctx, s.Stream)
	if err != nil {
		return Report{}, err
	}
	info := stream.CachedInfo()
	prior, err := s.coverage(ctx, pool, info.Created.UnixNano())
	if err != nil {
		return Report{}, err
	}
	if info.State.LastSeq < prior.through {
		return Report{}, ErrGeneration
	}
	if window < 0 || window >= info.Config.MaxAge || info.State.LastSeq >= math.MaxInt64 {
		return Report{}, ErrSubscription
	}
	pass := scan{
		Subscription: s, pool: pool, stream: stream, source: info, window: window,
		report:   Report{Generation: s.Generation, ThroughSequence: info.State.LastSeq},
		verified: make(map[uint64]struct{}),
		pending:  make(map[uint64]time.Time),
	}
	alerts, err := pass.advisories(ctx, broker, prior.start)
	pass.report.AdvisoriesAvailable = err == nil
	for _, seq := range alerts {
		msg, err := stream.GetMsg(ctx, seq)
		if errors.Is(err, js.ErrMsgNotFound) {
			if seq > prior.through {
				if seq > math.MaxInt64 {
					return Report{}, ErrSubscription
				}
				pass.unverified = append(pass.unverified, int64(seq))
			}
			continue
		}
		if err != nil {
			return Report{}, err
		}
		if err := pass.inspect(ctx, msg, true); err != nil {
			return Report{}, err
		}
		pass.report.Advisories++
	}
	err = walk(ctx, stream, s.Filter, max(prior.start, info.State.FirstSeq), info.State.LastSeq, func(m *js.RawStreamMsg) error {
		return pass.inspect(ctx, m, false)
	})
	if err != nil {
		return Report{}, err
	}
	final, err := stream.Info(ctx, js.WithDeletedDetails(true))
	if err != nil {
		return Report{}, err
	}
	if !pass.sameSource(final) || final.State.Lost != nil || final.State.NumDeleted != len(final.State.Deleted) {
		return Report{}, ErrGeneration
	}
	if window >= final.Config.MaxAge {
		return Report{}, ErrSubscription
	}
	if err := pass.complete(ctx, prior, final, began); err != nil {
		return Report{}, err
	}
	return pass.report, nil
}

type scan struct {
	Subscription
	pool       *pgxpool.Pool
	stream     js.Stream
	source     *js.StreamInfo
	window     time.Duration
	report     Report
	verified   map[uint64]struct{}
	pending    map[uint64]time.Time
	unverified []int64
}

func (p *scan) seen(seq uint64) bool {
	if _, ok := p.verified[seq]; ok {
		return true
	}
	_, ok := p.pending[seq]
	return ok
}

func (p *scan) sameSource(info *js.StreamInfo) bool {
	return info.Created.Equal(p.source.Created) && info.State.LastSeq >= p.source.State.LastSeq &&
		info.State.FirstSeq >= p.source.State.FirstSeq
}

func walk(ctx context.Context, stream js.Stream, filter string, first, last uint64, visit func(*js.RawStreamMsg) error) error {
	for next := max(first, 1); next <= last; {
		msg, err := stream.GetMsg(ctx, next, js.WithGetMsgSubject(filter))
		if errors.Is(err, js.ErrMsgNotFound) {
			break
		}
		if err != nil {
			return err
		}
		if msg.Sequence > last {
			break
		}
		if msg.Sequence < next || msg.Subject != filter {
			return ErrSubscription
		}
		if err := visit(msg); err != nil {
			return err
		}
		next = msg.Sequence + 1
	}
	return nil
}

func (p *scan) advisories(ctx context.Context, broker js.JetStream, start uint64) ([]uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stream, err := broker.Stream(ctx, "JS_ADVISORIES")
	if err != nil {
		return nil, err
	}
	state := stream.CachedInfo().State
	filter := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + p.Stream + "." + p.Durable
	var alerts []uint64
	err = walk(ctx, stream, filter, state.FirstSeq, state.LastSeq, func(m *js.RawStreamMsg) error {
		var a struct {
			Type     string    `json:"type"`
			Time     time.Time `json:"timestamp"`
			Stream   string    `json:"stream"`
			Consumer string    `json:"consumer"`
			Sequence uint64    `json:"stream_seq"`
		}
		if err := json.Unmarshal(m.Data, &a); err != nil || a.Type != "io.nats.jetstream.advisory.v1.max_deliver" ||
			a.Stream != p.Stream || a.Consumer != p.Durable || a.Sequence == 0 ||
			a.Time.Before(p.source.Created) || m.Time.Before(p.source.Created) {
			p.report.UnverifiedAdvisories++
			return nil //nolint:nilerr // malformed advisory is counted as unverified without aborting scan
		}
		if a.Sequence >= start && a.Sequence <= p.report.ThroughSequence {
			alerts = append(alerts, a.Sequence)
		}
		return nil
	})
	return alerts, err
}

func (p *scan) inspect(ctx context.Context, msg *js.RawStreamMsg, exhausted bool) error {
	if p.seen(msg.Sequence) {
		return nil
	}
	if msg.Subject != p.Filter {
		return ErrGeneration
	}
	d := inbox.Delivery{
		LogicalConsumer: p.LogicalConsumer, Stream: p.Stream, Generation: p.Generation, Sequence: msg.Sequence,
		Message: event.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data},
	}
	id, parseErr := event.Parse(d.Message)
	reason, err := captureReason(ctx, p.pool, d, id, parseErr)
	if err != nil {
		return err
	}
	if reason == "" {
		p.verified[msg.Sequence] = struct{}{}
		return nil
	}
	if !exhausted && time.Since(msg.Time) < p.window {
		p.pending[msg.Sequence] = msg.Time
		return nil
	}
	info, err := p.stream.Info(ctx)
	if err != nil {
		return err
	}
	if !p.sameSource(info) {
		return ErrGeneration
	}
	err = inbox.Transact(ctx, p.pool, func(tx pgx.Tx) error {
		reason, err := captureReason(ctx, tx, d, id, parseErr)
		if err != nil || reason == "" {
			return err
		}
		if exhausted && reason == inbox.Missing {
			reason = inbox.Exhausted
		}
		if err := inbox.CaptureTx(ctx, tx, d, reason); err != nil {
			return err
		}
		p.report.Captured++
		return nil
	})
	if err == nil {
		p.verified[msg.Sequence] = struct{}{}
	}
	return err
}

func captureReason(ctx context.Context, db inbox.RowQuerier, d inbox.Delivery, id event.Identity, parseErr error) (inbox.Reason, error) {
	reason := inbox.Missing
	switch {
	case errors.Is(parseErr, event.ErrUnsupported):
		reason = inbox.Incompatible
	case parseErr != nil:
		reason = inbox.Invalid
	default:
		matched, err := inbox.Match(ctx, db, d.LogicalConsumer, id)
		if matched {
			return "", nil
		}
		if errors.Is(err, inbox.ErrConflict) {
			reason = inbox.Conflict
		} else if err != nil {
			return "", err
		}
	}
	saved, err := inbox.MatchQuarantine(ctx, db, d)
	if errors.Is(err, inbox.ErrConflict) {
		return "", ErrGeneration
	}
	if err != nil || saved {
		return "", err
	}
	return reason, nil
}
