package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Outcome string

const (
	OutcomeCreated      Outcome = "created"
	OutcomeReplayed     Outcome = "replayed"
	OutcomeReplayedRace Outcome = "replayed_race"
	OutcomeMismatch     Outcome = "mismatch"
	OutcomeDenied       Outcome = "denied"
	OutcomeUnknown      Outcome = "unknown"
	OutcomeInProgress   Outcome = "in_progress"
	OutcomeAborted      Outcome = "aborted"
)

var (
	ErrMismatch   = errors.New("operation key reused for different intent")
	ErrUnresolved = errors.New("winning receipt unavailable")
)

type Scope struct {
	TenantID, PrincipalID, Operation, Key string
}

func (s Scope) Ref() string {
	for _, part := range []string{s.TenantID, s.PrincipalID, s.Operation, s.Key} {
		if part == "" || strings.ContainsAny(part, "|\x00\r\n") {
			return ""
		}
	}
	sum := sha256.Sum256([]byte("v1|" + s.TenantID + "|" + s.PrincipalID + "|" + s.Operation + "|" + s.Key))
	return hex.EncodeToString(sum[:8])
}

type Receipt struct {
	ComparisonVersion int
	Intent            jsontext.Value
	ResponseVersion   int
	HTTPStatus        int
	Response          jsontext.Value
}

type Match func(version int, intent jsontext.Value) (bool, error)

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const lookupSQL = `SELECT comparison_version, intent, response_version, http_status, response
	FROM app.request_receipt
	WHERE tenant_id=$1 AND principal_id=$2 AND operation=$3 AND idempotency_key=$4`

func CheckReplay(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, lookupSQL+" LIMIT 0", nil, nil, nil, nil)
	return err
}

func Lookup(ctx context.Context, db RowQuerier, scope Scope) (Receipt, error) {
	var saved Receipt
	err := db.QueryRow(ctx, lookupSQL, scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key).
		Scan(&saved.ComparisonVersion, (*[]byte)(&saved.Intent), &saved.ResponseVersion, &saved.HTTPStatus, (*[]byte)(&saved.Response))
	if err != nil {
		return Receipt{}, err
	}
	return saved, nil
}

func (saved Receipt) Match(match Match) (Receipt, error) {
	equal, err := match(saved.ComparisonVersion, saved.Intent)
	if err != nil {
		return Receipt{}, err
	}
	if !equal {
		return Receipt{}, ErrMismatch
	}
	return saved, nil
}

func jsonTextParam(v jsontext.Value) *string {
	if v == nil {
		return nil
	}
	return new(string(v))
}

func SaveTx(ctx context.Context, tx pgx.Tx, scope Scope, candidate Receipt) (receipt Receipt, inserted bool, err error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.request_receipt
		(tenant_id, principal_id, operation, idempotency_key, comparison_version,
		 intent, response_version, http_status, response)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (tenant_id, principal_id, operation, idempotency_key) DO NOTHING`,
		scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key, candidate.ComparisonVersion,
		jsonTextParam(candidate.Intent), candidate.ResponseVersion, candidate.HTTPStatus, jsonTextParam(candidate.Response))
	if err != nil {
		return Receipt{}, false, err
	}
	if tag.RowsAffected() == 1 {
		return candidate, true, nil
	}
	saved, err := Lookup(ctx, tx, scope)
	if errors.Is(err, pgx.ErrNoRows) {
		return Receipt{}, false, ErrUnresolved
	}
	return saved, false, err
}
