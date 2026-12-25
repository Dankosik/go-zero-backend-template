package repository

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/internal/drafted"
	ordersv1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	CreateOperation           = "create_draft"
	draftAcquireTimeout       = 50 * time.Millisecond
	draftSlowAcquireThreshold = 10 * time.Millisecond
	draftReadTimeout          = 450 * time.Millisecond
	draftCommitReserve        = 550 * time.Millisecond
)

var (
	ErrUnknown     = errors.New("draft outcome unknown")
	ErrUnavailable = errors.New("draft unavailable")
)

type MismatchError struct {
	SavedProduct uuid.UUID
}

func (*MismatchError) Error() string { return "operation key reused for different draft" }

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
	if s.Pool == nil {
		return ErrUnavailable
	}
	if _, err := s.Pool.Exec(ctx, lookupSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return err
	}
	if err := idempotency.CheckReplay(ctx, s.Pool); err != nil {
		return err
	}
	_, err := s.Pool.Exec(ctx, cancelAuthSQL+" LIMIT 0", nil, nil)
	return err
}

func (s Store) draftDB() postgres.Observer {
	return postgres.Observer{
		Pool:      s.Pool,
		Message:   "orders draft postgres",
		MapCommit: mapDraftCommit,
	}
}

func mapDraftCommit(err error) postgres.Result {
	_, cause := postgres.Classify(context.Background(), err)
	if errors.Is(err, postgres.ErrCommitAborted) {
		return postgres.Result{Outcome: "aborted", Cause: cause, Err: errors.Join(ErrUnavailable, err)}
	}
	return postgres.Result{Outcome: "outcome_unknown", Cause: cause, Err: errors.Join(ErrUnknown, err)}
}

func (s Store) Lookup(ctx context.Context, req Request) (Response, error) {
	readCtx, cancel := correlation.OperationContext(ctx, draftReadTimeout)
	defer cancel()
	conn, err := s.draftDB().Acquire(readCtx, draftAcquireTimeout, draftSlowAcquireThreshold)
	if err != nil {
		return Response{}, err
	}
	defer conn.Release()
	resp, err := lookup(readCtx, conn, req)
	if err == nil {
		idempotency.RecordOutcome(ctx, CreateOperation, idempotency.OutcomeReplayed)
		return resp, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		recordCreateDraftOutcome(ctx, err)
	}
	return Response{}, err
}

func lookup(ctx context.Context, db idempotency.RowQuerier, req Request) (Response, error) {
	var comparison, representation, status int
	var intent Intent
	var result Response
	err := db.QueryRow(ctx, lookupSQL,
		req.TenantID, req.PrincipalID, req.Key).Scan(&comparison, &intent, &representation, &status, &result)
	if err != nil {
		return Response{}, err
	}
	if comparison != 1 || representation != 1 || status != http.StatusCreated {
		return Response{}, ErrUnknown
	}
	if intent != req.Intent {
		product, ok := strict.ParseUUID(intent.ProductID)
		if !ok {
			return Response{}, ErrUnknown
		}
		return Response{}, &MismatchError{SavedProduct: product}
	}
	return result, nil
}

type draftWriteOutcome struct {
	resp    Response
	outcome idempotency.Outcome
}

func (s Store) Save(ctx context.Context, req Request, permit func() bool) (Response, error) {
	if s.Pool == nil || s.Inserter == nil || permit == nil {
		return Response{}, ErrUnavailable
	}
	work, stop := postgres.WorkContext(ctx, draftCommitReserve)
	defer stop()
	db := s.draftDB()
	conn, err := db.Acquire(work, draftAcquireTimeout, draftSlowAcquireThreshold)
	if err != nil {
		return Response{}, err
	}
	defer conn.Release()
	got, err := postgres.Write(ctx, conn, draftCommitReserve, db, func(ctx context.Context, tx pgx.Tx) (draftWriteOutcome, bool, error) {
		return saveDraftTx(ctx, tx, s.Inserter, req, permit)
	})
	if err != nil {
		recordCreateDraftOutcome(ctx, err)
		return Response{}, err
	}
	idempotency.RecordOutcome(ctx, CreateOperation, got.outcome)
	return got.resp, nil
}

func recordCreateDraftOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, ErrUnknown), errors.Is(err, postgres.ErrCommitUnknown):
		idempotency.RecordOutcome(ctx, CreateOperation, idempotency.OutcomeUnknown)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, CreateOperation, idempotency.OutcomeAborted)
	default:
		if _, ok := errors.AsType[*MismatchError](err); ok {
			idempotency.RecordOutcome(ctx, CreateOperation, idempotency.OutcomeMismatch)
		}
	}
}

func saveDraftTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], req Request, permit func() bool) (draftWriteOutcome, bool, error) {
	if !permit() {
		return draftWriteOutcome{}, false, ErrUnavailable
	}
	id := uuid.NewV7()
	result := Response{Intent: req.Intent, DraftID: id.String(), Revision: 1, Status: "draft"}
	var at time.Time
	err := tx.QueryRow(ctx, `INSERT INTO app.order_draft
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
			return draftWriteOutcome{}, false, ErrUnknown
		}
		if err != nil {
			return draftWriteOutcome{}, false, err
		}
		return draftWriteOutcome{resp: saved, outcome: idempotency.OutcomeReplayedRace}, false, nil
	}
	if err != nil {
		return draftWriteOutcome{}, false, err
	}
	result.ExpiresAt = result.ExpiresAt.UTC()
	if err := record(ctx, tx, client, req, result, at); err != nil {
		return draftWriteOutcome{}, false, err
	}
	return draftWriteOutcome{resp: result, outcome: idempotency.OutcomeCreated}, true, nil
}

func record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], req Request, result Response, at time.Time) error {
	id := uuid.NewV7()
	msg, err := drafted.Encode(id.String(), at.UTC(), &ordersv1.OrderDrafted{
		DraftId: result.DraftID, ProductId: result.ProductID, Quantity: &result.Quantity,
		AmountMinor: &result.AmountMinor, Currency: result.Currency, OfferRevision: &result.OfferRevision,
	})
	if err != nil {
		return err
	}
	pub, err := outbox.Record(ctx, tx, client, drafted.Destination, msg)
	if err != nil {
		return err
	}
	check := expiry.DraftExpiryCheck{TenantID: req.TenantID, DraftID: result.DraftID, Revision: result.Revision}
	if err := expiry.Schedule(ctx, tx, client, check, result.ExpiresAt); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.draft_request
        (tenant_id, principal_id, operation, idempotency_key, comparison_version,
         intent, response_version, http_status, response, draft_id, event_id,
         publication_job_id, publication_binding)
        VALUES ($1,$2,'create_draft',$3,1,$4,1,$5,$6,$7,$8,$9,$10)`,
		req.TenantID, req.PrincipalID, req.Key, req.Intent, http.StatusCreated, result,
		result.DraftID, pub.EventID, pub.JobID, pub.Binding[:])
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrUnavailable
	}
	return nil
}
