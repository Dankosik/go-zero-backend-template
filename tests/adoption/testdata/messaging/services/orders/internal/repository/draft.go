package repository

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	ordersv1 "example.com/backend/tests/adoption/testdata/messaging/internal/gen/events/orders/v1"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiry"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

var (
	ErrMismatch    = errors.New("operation key reused for different draft")
	ErrUnknown     = errors.New("draft outcome unknown")
	ErrUnavailable = errors.New("draft unavailable")
)

type Intent struct {
	ProductID     string `json:"productId"`
	Quantity      int32  `json:"quantity"`
	AmountMinor   int64  `json:"amountMinor"`
	Currency      string `json:"currency"`
	OfferRevision int64  `json:"offerRevision"`
}

type Request struct {
	TenantID, PrincipalID, Key string
	Intent                     Intent
}

type Response struct {
	Intent
	DraftID   string    `json:"draftId"`
	Status    string    `json:"status"`
	Revision  int64     `json:"revision"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type Store struct {
	Pool     *pgxpool.Pool
	Inserter *river.Client[pgx.Tx]
}

const lookupSQL = `SELECT comparison_version, intent, response_version, http_status, response
        FROM app.draft_request WHERE tenant_id=$1 AND principal_id=$2
        AND operation='create_draft' AND idempotency_key=$3`

func (s Store) CheckReplay(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, lookupSQL+" LIMIT 0", nil, nil, nil)
	return err
}

func (s Store) Lookup(ctx context.Context, req Request) (Response, error) {
	return lookup(ctx, s.Pool, req)
}

type reader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func lookup(ctx context.Context, db reader, req Request) (Response, error) {
	var comparison, representation, status int
	var intent Intent
	var result Response
	err := db.QueryRow(ctx, lookupSQL,
		req.TenantID, req.PrincipalID, req.Key).Scan(&comparison, &intent, &representation, &status, &result)
	if err != nil {
		return Response{}, err
	}
	if comparison != 1 || representation != 1 || status != 201 {
		return Response{}, ErrUnknown
	}
	if intent != req.Intent {
		return Response{}, ErrMismatch
	}
	return result, nil
}

func (s Store) Save(ctx context.Context, req Request, permit func() bool) (Response, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Response{}, err
	}
	commitReturned := false
	defer func() {
		if commitReturned {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='800ms'`); err != nil {
		return Response{}, err
	}
	if !permit() {
		return Response{}, ErrUnavailable
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Response{}, err
	}
	result := Response{Intent: req.Intent, DraftID: id.String(), Revision: 1, Status: "draft"}
	var at time.Time
	err = tx.QueryRow(ctx, `INSERT INTO app.order_draft
        (tenant_id, draft_id, principal_id, idempotency_key, product_id, quantity,
         amount_minor, currency, offer_revision, expires_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,now() + interval '30 minutes')
        ON CONFLICT (tenant_id, principal_id, idempotency_key) DO NOTHING
        RETURNING now(), expires_at`, req.TenantID, result.DraftID, req.PrincipalID, req.Key,
		result.ProductID, result.Quantity, result.AmountMinor, result.Currency, result.OfferRevision).
		Scan(&at, &result.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		saved, err := lookup(ctx, tx, req)
		if errors.Is(err, pgx.ErrNoRows) {
			return Response{}, ErrUnknown
		}
		return saved, err
	}
	if err != nil {
		return Response{}, err
	}
	result.ExpiresAt = result.ExpiresAt.UTC()
	if err := record(ctx, tx, s.Inserter, req, result, at); err != nil {
		return Response{}, err
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	err = tx.Commit(ctx)
	commitReturned = true
	if err != nil {
		return Response{}, commitFailure(err)
	}
	return result, nil
}

func record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], req Request, result Response, at time.Time) error {
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	msg, err := drafted.Encode(id.String(), at.UTC(), &ordersv1.OrderDrafted{
		DraftId: result.DraftID, ProductId: result.ProductID, Quantity: &result.Quantity,
		AmountMinor: &result.AmountMinor, Currency: result.Currency, OfferRevision: &result.OfferRevision,
	})
	if err != nil {
		return err
	}
	if trace := event.Traceparent(ctx); trace != "" {
		msg.Header["traceparent"] = []string{trace}
	}
	pub, err := outbox.New(drafted.Destination, msg)
	if err != nil {
		return err
	}
	jobID, err := outbox.Enqueue(ctx, tx, client, pub)
	if err != nil {
		return err
	}
	check := expiry.DraftExpiryCheck{TenantID: req.TenantID, DraftID: result.DraftID, Revision: result.Revision}
	if err := expiry.Schedule(ctx, tx, client, check, result.ExpiresAt); err != nil {
		return err
	}
	binding := pub.Binding()
	tag, err := tx.Exec(ctx, `INSERT INTO app.draft_request
        (tenant_id, principal_id, operation, idempotency_key, comparison_version,
         intent, response_version, http_status, response, draft_id, event_id,
         publication_job_id, publication_binding)
        VALUES ($1,$2,'create_draft',$3,1,$4,1,201,$5,$6,$7,$8,$9)`,
		req.TenantID, req.PrincipalID, req.Key, req.Intent, result,
		result.DraftID, pub.EventID, jobID, binding[:])
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrUnavailable
	}
	return nil
}

func commitFailure(err error) error {
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		return ErrUnavailable
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && (pg.Code == "40001" || pg.Code == "40P01") {
		return ErrUnavailable
	}
	return ErrUnknown
}
