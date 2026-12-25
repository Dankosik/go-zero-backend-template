package outbox

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
)

type Routes map[event.Binding]string

func (r Routes) destination(id event.Identity) string {
	return r[event.Binding{Subject: id.Subject, Source: id.Source, Type: id.Type, Schema: id.Schema}]
}

func (r Routes) Record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], msg event.Message) (Recording, error) {
	id, err := event.Parse(msg)
	if err != nil {
		return Recording{}, ErrInvalid
	}
	pub, err := recordWithIdentity(ctx, tx, client, r.destination(id), msg, id)
	if err != nil {
		return Recording{}, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.outbox_publication (job_id,event_id,binding)
		VALUES ($1,$2,$3)`, pub.JobID, pub.EventID, pub.Binding[:])
	if err != nil {
		return Recording{}, err
	}
	if tag.RowsAffected() != 1 {
		return Recording{}, ErrInvalid
	}
	return pub, nil
}

func (r Routes) Valid() bool {
	for binding, destination := range r {
		if !binding.Valid() || !validDestination(destination) {
			return false
		}
	}
	return len(r) != 0
}

func (r Routes) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !r.Valid() || pool == nil {
		return ErrInvalid
	}
	_, err := pool.Exec(ctx, "SELECT job_id,event_id,binding FROM app.outbox_publication LIMIT 0")
	return err
}

func (r Routes) Authorize(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub PublishEventV1) error {
	if pool == nil {
		return ErrInvalid
	}
	_, id, err := pub.message(event.Parse, false)
	if err != nil || r.destination(id) != pub.Destination {
		return ErrInvalid
	}
	binding := pub.Binding()
	var approved bool
	err = pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.outbox_publication
		WHERE job_id=$1 AND event_id=$2 AND binding=$3)`, jobID, pub.EventID, binding[:]).Scan(&approved)
	if err == nil && !approved {
		return ErrInvalid
	}
	return err
}
