package repository

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	CancelOperation      = "cancel_draft"
	cancelAcquireTimeout = 50 * time.Millisecond
	cancelWriteTimeout   = 1350 * time.Millisecond
	cancelCommitReserve  = 550 * time.Millisecond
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

type CancelRequest struct {
	TenantID    string
	PrincipalID string
	Key         string
	Intent      CancelIntent
	CanOrder    func(uuid.UUID) bool
}

type CancelResponse struct {
	DraftID  string `json:"draftId"`
	Status   string `json:"status"`
	Revision int64  `json:"revision"`
}

const cancelAuthSQL = `SELECT principal_id, product_id
	FROM app.order_draft
	WHERE tenant_id=$1 AND draft_id=$2`

func validCanonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func encodeCancelReceipt(intent CancelIntent, resp CancelResponse) (idempotency.Receipt, error) {
	rawIntent, err := jsonv2.Marshal(intent)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	rawResp, err := jsonv2.Marshal(resp)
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

func (s Store) Cancel(parent context.Context, req CancelRequest) (CancelResponse, idempotency.Outcome, error) {
	if req.CanOrder == nil || !validCanonicalUUID(req.TenantID) || !validCanonicalUUID(req.PrincipalID) {
		return CancelResponse{}, "", ErrForbidden
	}
	if !validCanonicalUUID(req.Key) || !validCanonicalUUID(req.Intent.DraftID) ||
		req.Intent.ExpectedRevision < 1 || req.Intent.ExpectedRevision == math.MaxInt64 {
		return CancelResponse{}, "", ErrInvalidInput
	}
	if s.Pool == nil {
		return CancelResponse{}, "", ErrUnavailable
	}
	scope := idempotency.Scope{
		TenantID:    req.TenantID,
		PrincipalID: req.PrincipalID,
		Operation:   CancelOperation,
		Key:         req.Key,
	}
	if local.OperationRef(parent) == "" {
		parent = local.WithOperationRef(parent, scope.Ref())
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
	op, cancel := local.OperationContext(parent, cancelWriteTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, cancelCommitReserve)
	defer stop()

	conn, err := s.acquireCancel(work)
	if err != nil {
		return CancelResponse{}, "", err
	}
	release := true
	defer func() {
		if release {
			conn.Release()
		}
	}()
	lookupStart := time.Now()
	saved, err := idempotency.Lookup(work, conn, scope)
	if err == nil {
		resp, replayErr := replayCancel(work, conn, req, saved)
		release = false
		conn.Release()
		if replayErr = s.classifyAndObserveCancel(work, "replay", lookupStart, replayErr); replayErr != nil {
			return CancelResponse{}, "", replayErr
		}
		return resp, idempotency.OutcomeReplayed, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		release = false
		conn.Release()
		return CancelResponse{}, "", s.classifyAndObserveCancel(work, "replay", lookupStart, err)
	}
	release = false

	type writeOutcome struct {
		resp    CancelResponse
		outcome idempotency.Outcome
	}
	got, err := postgres.Write(op, work, conn, s.reportCancelWrite, func(tx pgx.Tx) (writeOutcome, bool, error) {
		saved, inserted, err := idempotency.SaveTx(work, tx, scope, candReceipt)
		if err != nil {
			return writeOutcome{}, false, err
		}
		if !inserted {
			resp, err := replayCancel(work, tx, req, saved)
			if err != nil {
				return writeOutcome{}, false, err
			}
			return writeOutcome{resp: resp, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		var productID uuid.UUID
		var status string
		var revision int64
		err = tx.QueryRow(work, `SELECT product_id, status, revision
			FROM app.order_draft
			WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
			FOR UPDATE`, req.TenantID, req.Intent.DraftID, req.PrincipalID).Scan(&productID, &status, &revision)
		if errors.Is(err, pgx.ErrNoRows) {
			return writeOutcome{}, false, ErrNotFound
		}
		if err != nil {
			return writeOutcome{}, false, err
		}
		if !req.CanOrder(productID) {
			return writeOutcome{}, false, ErrForbidden
		}
		if status == "expired" {
			return writeOutcome{}, false, ErrExpired
		}
		if status != "draft" || revision != req.Intent.ExpectedRevision {
			return writeOutcome{}, false, ErrVersionConflict
		}
		var nextRevision int64
		err = tx.QueryRow(work, `UPDATE app.order_draft
			SET status='cancelled', revision=revision+1
			WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
			  AND status='draft' AND revision=$4 AND expires_at > clock_timestamp()
			RETURNING revision`,
			req.TenantID, req.Intent.DraftID, req.PrincipalID, req.Intent.ExpectedRevision).Scan(&nextRevision)
		if errors.Is(err, pgx.ErrNoRows) {
			return writeOutcome{}, false, ErrExpired
		}
		if err != nil {
			return writeOutcome{}, false, err
		}
		if nextRevision != candResp.Revision {
			return writeOutcome{}, false, ErrInvariant
		}
		return writeOutcome{resp: candResp, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		return CancelResponse{}, "", err
	}
	return got.resp, got.outcome, nil
}

func replayCancel(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, saved idempotency.Receipt) (CancelResponse, error) {
	var resp CancelResponse
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusOK ||
		jsonv2.Unmarshal(saved.Response, &resp, jsonv2.RejectUnknownMembers(true)) != nil ||
		!validCanonicalUUID(resp.DraftID) || resp.Status != "cancelled" || resp.Revision < 2 {
		return CancelResponse{}, idempotency.ErrUnresolved
	}
	if err := authorizeSavedDraft(ctx, db, req, resp.DraftID); err != nil {
		return CancelResponse{}, err
	}
	_, err := saved.Match(func(version int, raw json.RawMessage) (bool, error) {
		var original CancelIntent
		if version != 1 || jsonv2.Unmarshal(raw, &original, jsonv2.RejectUnknownMembers(true)) != nil ||
			!validCanonicalUUID(original.DraftID) || original.ExpectedRevision < 1 || original.ExpectedRevision == math.MaxInt64 ||
			original.DraftID != resp.DraftID || original.ExpectedRevision+1 != resp.Revision {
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

func (s Store) acquireCancel(ctx context.Context) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := postgres.Acquire(ctx, s.Pool, cancelAcquireTimeout)
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, s.classifyAndObserveCancel(ctx, "acquire", start, err)
	}
	_, cause := postgres.Classify(ctx, err)
	postgres.Observe(ctx, s.Pool, "orders cancel postgres", "acquire", time.Since(start), "unavailable", cause)
	return nil, ErrUnavailable
}

func (s Store) reportCancelWrite(ctx context.Context, phase string, start time.Time, err error) error {
	if phase == "commit" {
		mapped := classifyCancelCommit(err)
		_, cause := postgres.Classify(ctx, err)
		postgres.Observe(ctx, s.Pool, "orders cancel postgres", phase, time.Since(start), cancelOutcomeLabel(mapped), cause)
		return mapped
	}
	if phase == "rollback" {
		_, cause := postgres.Classify(ctx, err)
		postgres.Observe(ctx, s.Pool, "orders cancel postgres", phase, time.Since(start), cancelOutcomeLabel(err), cause)
		return err
	}
	if err != nil {
		return s.classifyAndObserveCancel(ctx, phase, start, err)
	}
	if phase == "write" {
		postgres.Observe(ctx, s.Pool, "orders cancel postgres", phase, time.Since(start), "ok", "none")
	}
	return nil
}

func (s Store) classifyAndObserveCancel(ctx context.Context, phase string, start time.Time, err error) error {
	mapped, cause := classifyCancelError(ctx, err)
	postgres.Observe(ctx, s.Pool, "orders cancel postgres", phase, time.Since(start), cancelOutcomeLabel(mapped), cause)
	return mapped
}

func classifyCancelCommit(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return errors.Join(ErrUnknown, err)
	}
	if errors.Is(err, postgres.ErrCommitAborted) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errors.Join(ErrUnavailable, err)
	}
	return errors.Join(ErrUnknown, err)
}

func classifyCancelError(ctx context.Context, err error) (error, string) {
	if err == nil {
		return nil, "none"
	}
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return errors.Join(ErrUnknown, err), "unresolved"
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.ErrMismatch, "mismatch"
	case errors.Is(err, errReplayDenied):
		return errReplayDenied, "replay_denied"
	case errors.Is(err, ErrForbidden):
		return ErrForbidden, "denied"
	case errors.Is(err, ErrNotFound):
		return ErrNotFound, "not_found"
	case errors.Is(err, ErrExpired):
		return ErrExpired, "expired"
	case errors.Is(err, ErrVersionConflict):
		return ErrVersionConflict, "version_conflict"
	case errors.Is(err, ErrInvariant):
		return ErrInvariant, "invariant"
	}
	kind, cause := postgres.Classify(ctx, err)
	switch kind {
	case postgres.Canceled:
		return context.Canceled, cause
	case postgres.Timeout:
		return context.DeadlineExceeded, cause
	default:
		return errors.Join(ErrUnavailable, err), cause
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

func cancelOutcomeLabel(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrUnknown), errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return "outcome_unknown"
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch"
	case errors.Is(err, ErrForbidden):
		return "denied"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrExpired), errors.Is(err, ErrVersionConflict):
		return "conflict"
	case errors.Is(err, postgres.ErrCommitAborted):
		return "aborted"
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
