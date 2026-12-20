package repair

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox"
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
}

func Inspect(ctx context.Context, js jetstream.JetStream, pub outbox.PublishEventV1) (Evidence, error) {
	want, err := pub.Message()
	if err != nil {
		return Evidence{}, err
	}
	stream, err := js.Stream(ctx, pub.Destination)
	if err != nil {
		return Evidence{}, ErrHistory
	}
	info := stream.CachedInfo()
	result := Evidence{Created: info.Created, First: info.State.FirstSeq, Last: info.State.LastSeq}
	for seq := result.First; seq > 0 && seq <= result.Last; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil || raw.Sequence != seq {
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
	if err != nil || !after.Created.Equal(result.Created) || after.State.FirstSeq != result.First || after.State.LastSeq != result.Last {
		return Evidence{}, ErrHistory
	}
	return result, nil
}

func mentions(raw *jetstream.RawStreamMsg, id string) bool {
	for key, values := range raw.Header {
		if (strings.EqualFold(key, "ce-id") || strings.EqualFold(key, "Nats-Msg-Id")) && slices.Contains(values, id) {
			return true
		}
	}
	return false
}

type Case struct {
	State       string
	Attempt     int
	Confirmed   bool
	Publication outbox.PublishEventV1
	locked      pgx.Tx
	jobID       int64
}

func Lock(ctx context.Context, tx pgx.Tx, jobID int64) (Case, error) {
	c := Case{locked: tx, jobID: jobID}
	err := tx.QueryRow(ctx, `SELECT state::text, attempt, metadata ? 'publication', args
		FROM app.river_job WHERE id=$1 AND kind=$2 AND queue=$3 AND state IN ('cancelled', 'discarded')
		FOR UPDATE`, jobID, outbox.Kind, outbox.Queue).Scan(&c.State, &c.Attempt, &c.Confirmed, &c.Publication)
	if errors.Is(err, pgx.ErrNoRows) {
		return Case{}, ErrIneligible
	}
	if err != nil {
		return Case{}, err
	}
	if _, err := c.Publication.Message(); err != nil {
		return Case{}, err
	}
	return c, nil
}

func (c Case) Retry(ctx context.Context, client *river.Client[pgx.Tx], evidence Evidence) error {
	if c.locked == nil || c.Confirmed || evidence.Created.IsZero() || evidence.Accepted != 0 {
		return ErrIneligible
	}
	job, err := client.JobRetryTx(ctx, c.locked, c.jobID)
	if errors.Is(err, rivertype.ErrNotFound) {
		return ErrIneligible
	}
	if err != nil {
		return err
	}
	if job.ID != c.jobID || job.State != rivertype.JobStateAvailable ||
		job.Kind != outbox.Kind || job.Queue != outbox.Queue || job.Attempt != c.Attempt ||
		job.FinalizedAt != nil || job.MaxAttempts <= job.Attempt {
		return ErrIneligible
	}
	return nil
}
