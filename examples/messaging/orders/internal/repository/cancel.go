package repository

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	CancelOperation            = "cancel_draft"
	cancelAcquireTimeout       = 50 * time.Millisecond
	cancelSlowAcquireThreshold = 10 * time.Millisecond
	cancelWriteTimeout         = 1350 * time.Millisecond
	cancelCommitReserve        = 550 * time.Millisecond
)

var (
	ErrNotFound        = errors.New("draft not found")
	ErrForbidden       = errors.New("draft access denied")
	errReplayDenied    = fmt.Errorf("draft replay: %w", ErrForbidden)
	ErrExpired         = errors.New("draft expired")
	ErrVersionConflict = errors.New("draft version conflict")
	ErrInvalidInput    = errors.New("invalid draft cancel input")
	ErrInvariant       = errors.New("unexpected draft revision")
)

type CancelIntent struct {
	DraftID          string `json:"draftId"`
	ExpectedRevision int64  `json:"expectedRevision"`
}

func (i CancelIntent) Valid() bool {
	return strict.ValidUUID(i.DraftID) && i.ExpectedRevision >= 1 && i.ExpectedRevision < math.MaxInt64
}

type CancelRequest struct {
	TenantID    string
	PrincipalID string
	Key         string
	Intent      CancelIntent
	CanOrder    func(uuid.UUID) bool
}

func (r CancelRequest) Scope() idempotency.Scope {
	return idempotency.Scope{
		TenantID:    r.TenantID,
		PrincipalID: r.PrincipalID,
		Operation:   CancelOperation,
		Key:         r.Key,
	}
}

type CancelResponse struct {
	DraftID  string `json:"draftId"`
	Status   string `json:"status"`
	Revision int64  `json:"revision"`
}

const cancelAuthSQL = `SELECT principal_id, product_id
	FROM app.order_draft
	WHERE tenant_id=$1 AND draft_id=$2`

func encodeCancelReceipt(intent CancelIntent, resp CancelResponse) (idempotency.Receipt, error) {
	rawIntent, err := json.Marshal(intent)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	rawResp, err := json.Marshal(resp)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: 1,
		Intent:            rawIntent,
		ResponseVersion:   1,
		HTTPStatus:        http.StatusOK,
		Response:          rawResp,
	}, nil
}

func (s Store) cancelDB() postgres.Observer {
	return postgres.Observer{
		Pool:      s.Pool,
		Message:   "orders cancel postgres",
		MapError:  mapCancelError,
		MapCommit: mapCancelCommit,
	}
}

type cancelWriteOutcome struct {
	resp    CancelResponse
	outcome idempotency.Outcome
}

func (s Store) Cancel(parent context.Context, req CancelRequest) (CancelResponse, idempotency.Outcome, error) {
	if req.CanOrder == nil || !strict.ValidUUID(req.TenantID) || !strict.ValidUUID(req.PrincipalID) {
		return CancelResponse{}, "", ErrForbidden
	}
	if !strict.ValidUUID(req.Key) || !req.Intent.Valid() {
		return CancelResponse{}, "", ErrInvalidInput
	}
	if s.Pool == nil {
		return CancelResponse{}, "", ErrUnavailable
	}
	scope := req.Scope()
	if correlation.OperationRef(parent) == "" {
		parent = correlation.WithOperationRef(parent, scope.Ref())
	}
	candResp := CancelResponse{
		DraftID:  req.Intent.DraftID,
		Status:   "cancelled",
		Revision: req.Intent.ExpectedRevision + 1,
	}
	candReceipt, err := encodeCancelReceipt(req.Intent, candResp)
	if err != nil {
		return CancelResponse{}, "", err
	}
	op, cancel := correlation.OperationContext(parent, cancelWriteTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, cancelCommitReserve)
	defer stop()

	db := s.cancelDB()
	conn, err := db.Acquire(work, cancelAcquireTimeout, cancelSlowAcquireThreshold)
	if err != nil {
		return CancelResponse{}, "", err
	}
	defer conn.Release()

	lookupStart := time.Now()
	saved, lookupErr := idempotency.Lookup(work, conn, scope)
	if lookupErr == nil {
		resp, replayErr := replayCancel(work, conn, req, saved)
		conn.Release()
		if replayErr := db.Observe(work, "replay", lookupStart, replayErr); replayErr != nil {
			recordCancelOutcome(parent, replayErr)
			return CancelResponse{}, "", replayErr
		}
		idempotency.RecordOutcome(parent, CancelOperation, idempotency.OutcomeReplayed)
		return resp, idempotency.OutcomeReplayed, nil
	}
	if !errors.Is(lookupErr, pgx.ErrNoRows) {
		conn.Release()
		return CancelResponse{}, "", db.Observe(work, "replay", lookupStart, lookupErr)
	}

	got, err := postgres.Write(op, conn, cancelCommitReserve, db, func(ctx context.Context, tx pgx.Tx) (cancelWriteOutcome, bool, error) {
		return cancelTx(ctx, tx, scope, req, candResp, candReceipt)
	})
	if err != nil {
		recordCancelOutcome(parent, err)
		return CancelResponse{}, "", err
	}
	idempotency.RecordOutcome(parent, CancelOperation, got.outcome)
	return got.resp, got.outcome, nil
}

func recordCancelOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, ErrUnknown), errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		idempotency.RecordOutcome(ctx, CancelOperation, idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		idempotency.RecordOutcome(ctx, CancelOperation, idempotency.OutcomeMismatch)
	case errors.Is(err, ErrForbidden):
		idempotency.RecordOutcome(ctx, CancelOperation, idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, CancelOperation, idempotency.OutcomeAborted)
	}
}

func cancelTx(ctx context.Context, tx pgx.Tx, scope idempotency.Scope, req CancelRequest, candResp CancelResponse, candReceipt idempotency.Receipt) (cancelWriteOutcome, bool, error) {
	saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candReceipt)
	if err != nil {
		return cancelWriteOutcome{}, false, err
	}
	if !inserted {
		resp, err := replayCancel(ctx, tx, req, saved)
		if err != nil {
			return cancelWriteOutcome{}, false, err
		}
		return cancelWriteOutcome{resp: resp, outcome: idempotency.OutcomeReplayedRace}, false, nil
	}
	var productID uuid.UUID
	var status string
	var revision int64
	err = tx.QueryRow(ctx, `SELECT product_id, status, revision
		FROM app.order_draft
		WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
		FOR UPDATE`, req.TenantID, req.Intent.DraftID, req.PrincipalID).Scan(&productID, &status, &revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return cancelWriteOutcome{}, false, ErrNotFound
	}
	if err != nil {
		return cancelWriteOutcome{}, false, err
	}
	if !req.CanOrder(productID) {
		return cancelWriteOutcome{}, false, ErrForbidden
	}
	if status == "expired" {
		return cancelWriteOutcome{}, false, ErrExpired
	}
	if status != "draft" || revision != req.Intent.ExpectedRevision {
		return cancelWriteOutcome{}, false, ErrVersionConflict
	}
	var nextRevision int64
	err = tx.QueryRow(ctx, `UPDATE app.order_draft
		SET status='cancelled', revision=revision+1
		WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
		  AND status='draft' AND revision=$4 AND expires_at > clock_timestamp()
		RETURNING revision`,
		req.TenantID, req.Intent.DraftID, req.PrincipalID, req.Intent.ExpectedRevision).Scan(&nextRevision)
	if errors.Is(err, pgx.ErrNoRows) {
		return cancelWriteOutcome{}, false, ErrExpired
	}
	if err != nil {
		return cancelWriteOutcome{}, false, err
	}
	if nextRevision != candResp.Revision {
		return cancelWriteOutcome{}, false, ErrInvariant
	}
	return cancelWriteOutcome{resp: candResp, outcome: idempotency.OutcomeCreated}, true, nil
}

func replayCancel(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, saved idempotency.Receipt) (CancelResponse, error) {
	var resp CancelResponse
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusOK ||
		json.Unmarshal(saved.Response, &resp, json.RejectUnknownMembers(true)) != nil ||
		!strict.ValidUUID(resp.DraftID) || resp.Status != "cancelled" || resp.Revision < 2 {
		return CancelResponse{}, idempotency.ErrUnresolved
	}
	if err := authorizeSavedDraft(ctx, db, req, resp.DraftID); err != nil {
		return CancelResponse{}, err
	}
	_, err := saved.Match(func(version int, raw jsontext.Value) (bool, error) {
		var original CancelIntent
		if version != 1 || json.Unmarshal(raw, &original, json.RejectUnknownMembers(true)) != nil ||
			!original.Valid() || original.DraftID != resp.DraftID || original.ExpectedRevision+1 != resp.Revision {
			return false, idempotency.ErrUnresolved
		}
		return original == req.Intent, nil
	})
	if errors.Is(err, idempotency.ErrMismatch) {
		if req.Intent.DraftID != resp.DraftID {
			if accessErr := authorizeTargetDraft(ctx, db, req, req.Intent.DraftID); accessErr != nil {
				return CancelResponse{}, accessErr
			}
		}
		return CancelResponse{}, idempotency.ErrMismatch
	}
	if err != nil {
		return CancelResponse{}, err
	}
	return resp, nil
}

func authorizeTargetDraft(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, draftID string) error {
	var ownerID, productID uuid.UUID
	err := db.QueryRow(ctx, cancelAuthSQL, req.TenantID, draftID).Scan(&ownerID, &productID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if ownerID.String() != req.PrincipalID {
		return ErrNotFound
	}
	if !req.CanOrder(productID) {
		return ErrForbidden
	}
	return nil
}

func authorizeSavedDraft(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, draftID string) error {
	err := authorizeTargetDraft(ctx, db, req, draftID)
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrForbidden) {
		return errReplayDenied
	}
	return err
}

func mapCancelCommit(err error) postgres.Result {
	_, cause := postgres.Classify(context.Background(), err)
	if errors.Is(err, postgres.ErrCommitAborted) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return postgres.Result{Outcome: "aborted", Cause: cause, Err: err}
		}
		return postgres.Result{Outcome: "aborted", Cause: cause, Err: errors.Join(ErrUnavailable, err)}
	}
	return postgres.Result{Outcome: "outcome_unknown", Cause: cause, Err: errors.Join(ErrUnknown, err)}
}

func mapCancelError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: errors.Join(ErrUnknown, err)}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, errReplayDenied):
		return postgres.Result{Outcome: "denied", Cause: "replay_denied", Err: errReplayDenied}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, ErrExpired):
		return postgres.Result{Outcome: "conflict", Cause: "expired", Err: ErrExpired}
	case errors.Is(err, ErrVersionConflict):
		return postgres.Result{Outcome: "conflict", Cause: "version_conflict", Err: ErrVersionConflict}
	case errors.Is(err, ErrInvariant):
		return postgres.Result{Outcome: "failed", Cause: "invariant", Err: ErrInvariant}
	}
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.DeadlineExceeded}
	default:
		return postgres.Result{Outcome: "unavailable", Cause: cause, Err: errors.Join(ErrUnavailable, err)}
	}
}

func CancelOperationOutcome(err error) string {
	switch {
	case errors.Is(err, ErrUnknown), errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return string(idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		return string(idempotency.OutcomeMismatch)
	case errors.Is(err, ErrForbidden):
		return string(idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		return string(idempotency.OutcomeAborted)
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	default:
		return "failed"
	}
}
