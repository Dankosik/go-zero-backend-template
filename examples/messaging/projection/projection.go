package projection

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
)

var (
	amended = event.Binding{
		Subject: "orders.amended.v1", Source: "urn:example:orders",
		Type: "example.orders.amended.v1", Schema: "urn:example:orders:drafted:v1",
	}
	applied = event.Binding{
		Subject: "projection.applied.v1", Source: "urn:example:projection",
		Type: "example.projection.applied.v1", Schema: "urn:example:orders:drafted:v1",
	}
)

const destination = "PROJECTIONS"

func Amended(id string, at time.Time, revision int64, payload *v1.OrderDrafted) (event.Message, error) {
	if revision < 2 || drafted.Validate(payload) != nil {
		return event.Message{}, event.ErrInvalid
	}
	data, err := proto.Marshal(payload)
	if err != nil {
		return event.Message{}, err
	}
	return amended.Encode(id, payload.GetDraftId(), revision, at, data)
}

func decode(d inbox.Delivery) (event.Identity, *v1.OrderDrafted, error) {
	if d.Stream != drafted.Destination {
		return event.Identity{}, nil, inbox.ErrInvalid
	}
	if d.Message.Subject == drafted.Subject {
		return drafted.Decode(d.Message)
	}
	id, err := amended.Parse(d.Message)
	if err != nil {
		return event.Identity{}, nil, err
	}
	p := new(v1.OrderDrafted)
	if id.Revision < 2 || id.CausationID != "" || proto.Unmarshal(d.Message.Data, p) != nil ||
		id.Entity != p.GetDraftId() || drafted.Validate(p) != nil {
		return event.Identity{}, nil, inbox.ErrInvalid
	}
	return id, p, nil
}

type Store struct {
	pool     *pgxpool.Pool
	inserter *river.Client[pgx.Tx]
}

func New(pool *pgxpool.Pool) (*Store, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool, inserter: client}, nil
}

func retainedDelivery(raw []byte, logical string) (inbox.Delivery, bool) {
	var d inbox.Delivery
	if json.Unmarshal(raw, &d) != nil || logical == "" || d.LogicalConsumer != logical ||
		d.Stream != drafted.Destination || d.Generation == "" || d.Sequence == 0 || d.Sequence > math.MaxInt64 ||
		d.Message.Data == nil {
		return inbox.Delivery{}, false
	}
	return d, true
}

func (s *Store) Apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
	id, payload, err := decode(d)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.projection_changes
		(logical_consumer, event_id, entity, revision, delivery)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, d.LogicalConsumer, id.ID, id.Entity, id.Revision, d)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		original, applied, err := loadRetainedChange(ctx, tx, d.LogicalConsumer, id)
		if err != nil || applied {
			return err
		}
		d = original
	}
	return s.advance(ctx, tx, d, id, payload)
}

func loadRetainedChange(ctx context.Context, tx pgx.Tx, logical string, id event.Identity) (inbox.Delivery, bool, error) {
	var raw []byte
	var status string
	err := tx.QueryRow(ctx, `SELECT delivery, status FROM app.projection_changes
		WHERE logical_consumer=$1 AND event_id=$2 AND entity=$3 AND revision=$4 FOR UPDATE`,
		logical, id.ID, id.Entity, id.Revision).Scan(&raw, &status)
	if errors.Is(err, pgx.ErrNoRows) || status == "conflict" {
		return inbox.Delivery{}, false, inbox.ErrConflict
	}
	if err != nil {
		return inbox.Delivery{}, false, err
	}
	original, ok := retainedDelivery(raw, logical)
	if !ok {
		return inbox.Delivery{}, false, inbox.ErrConflict
	}
	saved, _, err := decode(original)
	if err != nil || saved != id {
		return inbox.Delivery{}, false, inbox.ErrConflict
	}
	if status == "applied" {
		found, err := inbox.Match(ctx, tx, logical, id)
		if err == nil && !found {
			return inbox.Delivery{}, false, inbox.ErrConflict
		}
		return inbox.Delivery{}, true, err
	}
	return original, false, nil
}

func (s *Store) advance(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) error {
	if id.Revision > 1 {
		var current int64
		var product string
		var quantity int32
		err := tx.QueryRow(ctx, `SELECT revision, product_id::text, quantity FROM app.projection
			WHERE logical_consumer=$1 AND entity=$2 FOR UPDATE`, d.LogicalConsumer, id.Entity).
			Scan(&current, &product, &quantity)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current < id.Revision-1 {
			return nil
		}
		if current != id.Revision-1 || product != payload.GetProductId() || quantity == payload.GetQuantity() {
			return inbox.ErrConflict
		}
	}
	return inbox.ApplyTx(ctx, tx, d, id, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.projection AS p
			(logical_consumer, entity, product_id, quantity, revision) VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (logical_consumer,entity) DO UPDATE SET
				quantity=excluded.quantity, revision=excluded.revision
			WHERE p.revision=excluded.revision-1`,
			d.LogicalConsumer, id.Entity, payload.GetProductId(), payload.GetQuantity(), id.Revision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return inbox.ErrConflict
		}
		return s.enqueue(ctx, tx, d, id)
	})
}

func (s *Store) enqueue(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity) error {
	next, err := uuid.NewV7()
	if err != nil {
		return err
	}
	msg, err := applied.Encode(next.String(), id.Entity, id.Revision, time.Now(), d.Message.Data)
	if err != nil {
		return err
	}
	msg.Header["ce-causationid"] = []string{id.ID}
	pub, err := outbox.Record(ctx, tx, s.inserter, destination, msg)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.projection_changes SET status='applied',
		continuation_id=$3, publication_job_id=$4, publication_binding=$5
		WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`,
		d.LogicalConsumer, id.ID, pub.EventID, pub.JobID, pub.Binding[:])
	if err == nil && tag.RowsAffected() != 1 {
		return inbox.ErrConflict
	}
	return err
}

func (*Store) Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	id, payload, err := decode(d)
	if err != nil {
		return false, err
	}
	if found, err := inbox.Match(ctx, tx, d.LogicalConsumer, id); err != nil || !found {
		return false, err
	}
	var continuation string
	var binding, args []byte
	var jobMatches *bool
	err = tx.QueryRow(ctx, `SELECT c.continuation_id::text, c.publication_binding, j.args, j.kind=$5 AND j.queue=$6
		FROM app.projection_changes c JOIN app.projection p USING (logical_consumer, entity)
		LEFT JOIN app.river_job j ON j.id=c.publication_job_id
		WHERE c.logical_consumer=$1 AND c.event_id=$2 AND c.entity=$3 AND c.revision=$4
		AND c.status='applied' AND p.product_id=$7
		AND (p.revision>c.revision OR (p.revision=c.revision AND p.quantity=$8))`,
		d.LogicalConsumer, id.ID, id.Entity, id.Revision, outbox.Kind, outbox.Queue,
		payload.GetProductId(), payload.GetQuantity()).
		Scan(&continuation, &binding, &args, &jobMatches)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, inbox.ErrConflict
	}
	if err != nil {
		return false, err
	}
	if jobMatches == nil {
		return false, inbox.ErrUncertain
	}
	if !*jobMatches {
		return false, inbox.ErrConflict
	}
	var pub outbox.PublishEventV1
	if json.Unmarshal(args, &pub) != nil {
		return false, inbox.ErrConflict
	}
	digest := pub.Binding()
	if continuation != pub.EventID || !bytes.Equal(binding, digest[:]) {
		return false, inbox.ErrConflict
	}
	return true, nil
}

func (s *Store) Authorize(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != destination || pub.Subject != applied.Subject {
		return outbox.ErrInvalid
	}
	var authorized bool
	binding := pub.Binding()
	err := s.pool.QueryRow(ctx, `SELECT publication_binding=$3 FROM app.projection_changes
		WHERE publication_job_id=$1 AND continuation_id=$2 AND status='applied'`,
		jobID, pub.EventID, binding[:]).Scan(&authorized)
	if err == nil && !authorized {
		return outbox.ErrInvalid
	}
	return err
}
