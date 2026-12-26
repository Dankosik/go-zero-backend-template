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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/runtime/otelmetric"
)

const (
	scopeName       = "example.com/backend/internal/platform/idempotency"
	maxOperationLen = 64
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

var outcomeCounter = otelmetric.Bind(scopeName, func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("idempotency_outcomes_total")
})

func RecordOutcome(ctx context.Context, operation string, outcome Outcome) {
	if !validOperation(operation) || !validOutcome(outcome) {
		return
	}
	counter, err := outcomeCounter()
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("operation", operation),
		attribute.String("op_outcome", string(outcome)),
	)))
}

func validOutcome(outcome Outcome) bool {
	switch outcome {
	case OutcomeCreated, OutcomeReplayed, OutcomeReplayedRace, OutcomeMismatch,
		OutcomeDenied, OutcomeUnknown, OutcomeInProgress, OutcomeAborted:
		return true
	default:
		return false
	}
}

func validOperation(op string) bool {
	if op == "" || len(op) > maxOperationLen {
		return false
	}
	if op[0] < 'a' || op[0] > 'z' {
		return false
	}
	prevSep := false
	for i := 1; i < len(op); i++ {
		c := op[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			prevSep = false
		case c == '.' || c == '_' || c == '-':
			if prevSep {
				return false
			}
			prevSep = true
		default:
			return false
		}
	}
	return !prevSep
}

var (
	ErrInProgress = errors.New("matching operation in progress")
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

func SaveTx(ctx context.Context, tx pgx.Tx, scope Scope, candidate Receipt) (receipt Receipt, inserted bool, err error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.request_receipt
		(tenant_id, principal_id, operation, idempotency_key, comparison_version,
		 intent, response_version, http_status, response)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (tenant_id, principal_id, operation, idempotency_key) DO NOTHING`,
		scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key, candidate.ComparisonVersion,
		candidate.Intent, candidate.ResponseVersion, candidate.HTTPStatus, candidate.Response)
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
