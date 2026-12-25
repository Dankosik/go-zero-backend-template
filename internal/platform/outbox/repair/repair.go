package repair

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/outbox/record"
)

var (
	ErrIneligible = errors.New("publication_ineligible")
	ErrHistory    = errors.New("publication_history_unverified")
)

type Evidence struct {
	Created  time.Time
	First    uint64
	Last     uint64
	Accepted uint64
	verified inspection
}

type inspection struct {
	binding               [32]byte
	created               time.Time
	first, last, accepted uint64
}

func (e Evidence) snapshot(binding [32]byte) inspection {
	return inspection{
		binding:  binding,
		created:  e.Created,
		first:    e.First,
		last:     e.Last,
		accepted: e.Accepted,
	}
}

func Inspect(ctx context.Context, js jetstream.JetStream, pub outbox.PublishEventV1) (Evidence, error) {
	want, err := pub.Message()
	if err != nil {
		return Evidence{}, err
	}
	if js == nil {
		return Evidence{}, ErrHistory
	}
	stream, err := js.Stream(ctx, pub.Destination)
	if err != nil || stream == nil {
		return Evidence{}, ErrHistory
	}
	info := stream.CachedInfo()
	if info == nil || info.Created.IsZero() || (info.State.FirstSeq == 0 && info.State.LastSeq > 0) || info.State.Lost != nil {
		return Evidence{}, ErrHistory
	}
	result := Evidence{Created: info.Created, First: info.State.FirstSeq, Last: info.State.LastSeq}
	for seq := result.First; seq > 0 && seq <= result.Last; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil || raw == nil || raw.Sequence != seq {
			return Evidence{}, ErrHistory
		}
		if !mentions(raw, pub.EventID) {
			continue
		}
		got := event.Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data}
		id, err := event.Parse(got)
		if err != nil || id.ID != pub.EventID || got.Subject != want.Subject || !bytes.Equal(got.Data, want.Data) {
			return Evidence{}, ErrHistory
		}
		for key, values := range pub.ImmutableAttributes {
			if !slices.Equal(values, got.Header[key]) {
				return Evidence{}, ErrHistory
			}
		}
		for key := range got.Header {
			if strings.HasPrefix(strings.ToLower(key), "ce-") && pub.ImmutableAttributes[key] == nil {
				return Evidence{}, ErrHistory
			}
		}
		result.Accepted = seq
	}
	after, err := stream.Info(ctx)
	if err != nil || after == nil || after.State.Lost != nil || !after.Created.Equal(result.Created) || after.State.FirstSeq != result.First || after.State.LastSeq != result.Last {
		return Evidence{}, ErrHistory
	}
	result.verified = result.snapshot(pub.Binding())
	return result, nil
}

func mentions(raw *jetstream.RawStreamMsg, id string) bool {
	for key, values := range raw.Header {
		if (equalFoldASCII(key, "ce-id") || equalFoldASCII(key, "Nats-Msg-Id")) && slices.Contains(values, id) {
			return true
		}
	}
	return false
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

type Case struct {
	State       string
	Attempt     int
	Confirmed   bool
	Publication outbox.PublishEventV1
	locked      pgx.Tx
	jobID       int64
	original    claim
}

type claim struct {
	state     string
	attempt   int
	confirmed bool
	binding   [32]byte
}

func (c Case) snapshot() claim {
	return claim{
		state:     c.State,
		attempt:   c.Attempt,
		confirmed: c.Confirmed,
		binding:   c.Publication.Binding(),
	}
}

func LoadPublication(ctx context.Context, pool *pgxpool.Pool, jobID int64, state string, attempt int) (outbox.PublishEventV1, error) {
	if pool == nil {
		return outbox.PublishEventV1{}, ErrIneligible
	}
	var args []byte
	err := pool.QueryRow(ctx, `SELECT args FROM app.river_job
		WHERE id=$1 AND kind=$2 AND queue=$3 AND state=$4 AND attempt=$5`,
		jobID, outbox.Kind, outbox.Queue, state, attempt).Scan(&args)
	if errors.Is(err, pgx.ErrNoRows) {
		return outbox.PublishEventV1{}, ErrIneligible
	}
	if err != nil {
		return outbox.PublishEventV1{}, err
	}
	return decodePublication(args)
}

func decodePublication(args []byte) (outbox.PublishEventV1, error) {
	var pub outbox.PublishEventV1
	if err := json.Unmarshal(args, &pub); err != nil {
		return outbox.PublishEventV1{}, ErrIneligible
	}
	return pub, nil
}

func Lock(ctx context.Context, tx pgx.Tx, jobID int64) (Case, error) {
	if tx == nil {
		return Case{}, ErrIneligible
	}
	c := Case{locked: tx, jobID: jobID}
	var args []byte
	err := tx.QueryRow(ctx, `SELECT state::text, attempt, metadata ? 'publication', args
		FROM app.river_job WHERE id=$1 AND kind=$2 AND queue=$3 AND state IN ('cancelled', 'discarded')
		FOR UPDATE`, jobID, outbox.Kind, outbox.Queue).Scan(&c.State, &c.Attempt, &c.Confirmed, &args)
	if errors.Is(err, pgx.ErrNoRows) {
		return Case{}, ErrIneligible
	}
	if err != nil {
		return Case{}, err
	}
	c.Publication, err = decodePublication(args)
	if err != nil {
		return Case{}, err
	}
	if _, err := c.Publication.Message(); err != nil {
		return Case{}, err
	}
	c.original = c.snapshot()
	return c, nil
}

func (c Case) Matches(e Evidence) bool {
	return c.locked != nil && !e.Created.IsZero() && c.original == c.snapshot() && e.verified == e.snapshot(c.original.binding)
}

func (c Case) Retry(ctx context.Context, client *river.Client[pgx.Tx], evidence Evidence) error {
	if !c.Matches(evidence) || c.Confirmed || evidence.Accepted != 0 {
		return ErrIneligible
	}
	_, err := jobrepair.RetryTx(ctx, c.locked, client, jobrepair.Target{
		ID:      c.jobID,
		Kind:    outbox.Kind,
		Queue:   outbox.Queue,
		Attempt: c.Attempt,
	})
	if errors.Is(err, jobrepair.ErrNotFound) || errors.Is(err, jobrepair.ErrRunning) || errors.Is(err, jobrepair.ErrMismatch) {
		return ErrIneligible
	}
	return err
}
