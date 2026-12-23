package repair

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

const (
	ActionInspect = "inspect"
	ActionRetry   = "retry"
	ActionDispose = "dispose"

	NextRetryOrDispose            = "retry_or_dispose"
	NextDisposeAndReconcile       = "dispose_and_reconcile_subscribers"
	NextEscalateIncompleteHistory = "escalate_incomplete_history"
	NextMonitorRelay              = "monitor_relay_delivery"
	NextDisposed                  = "disposed"

	maxApprovalBytes = 16 << 10

	AccessSQL = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.outbox_publication', 'job_id', 'SELECT')
		AND has_column_privilege('app.outbox_publication', 'event_id', 'SELECT')
		AND has_column_privilege('app.outbox_publication', 'binding', 'SELECT')
		AND has_table_privilege('app.publication_repair', 'SELECT')
		AND has_table_privilege('app.publication_repair', 'INSERT')
		AND has_table_privilege('app.river_job', 'SELECT')
		AND has_column_privilege('app.river_job', 'state', 'UPDATE')
		AND has_column_privilege('app.river_job', 'max_attempts', 'UPDATE')
		AND has_column_privilege('app.river_job', 'metadata', 'UPDATE')
		AND has_column_privilege('app.river_job', 'finalized_at', 'UPDATE')
		AND has_column_privilege('app.river_job', 'scheduled_at', 'UPDATE')`
)

var ErrAccess = errors.New("publication_repair_access_failed")

type Config struct {
	Postgres     postgres.Config  `yaml:"Postgres"`
	JetStream    jetstream.Config `yaml:"JetStream"`
	Operator     string           `yaml:"Operator"`
	ApprovalFile string           `yaml:"ApprovalFile"`
}

type Approval struct {
	ID               string `json:"approval_id"`
	JobID            int64  `json:"job_id"`
	EventID          string `json:"event_id"`
	State            string `json:"state"`
	Attempt          int    `json:"attempt"`
	Actor            string `json:"actor"`
	Action           string `json:"action"`
	Reason           string `json:"reason"`
	DependentOutcome string `json:"dependent_outcome"`
}

type Report struct {
	JobID             int64  `json:"job_id"`
	Action            string `json:"action"`
	FirstSeq          uint64 `json:"first_seq"`
	LastSeq           uint64 `json:"last_seq"`
	AcceptedSeq       uint64 `json:"accepted_seq"`
	ConfirmedMetadata bool   `json:"confirmed_metadata"`
	HistoryComplete   bool   `json:"history_complete"`
	EligibleForRetry  bool   `json:"eligible_for_retry"`
	NextAction        string `json:"next_action"`
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (a Approval) Validate() error {
	id, err := uuid.Parse(a.ID)
	if err != nil || id == uuid.Nil || id.String() != a.ID {
		return outboxrepair.ErrIneligible
	}
	evt, err := uuid.Parse(a.EventID)
	if err != nil || evt.Version() != 7 || evt.Variant() != uuid.RFC4122 || evt.String() != a.EventID {
		return outboxrepair.ErrIneligible
	}
	if a.JobID <= 0 || a.Attempt < 0 || (a.State != "cancelled" && a.State != "discarded") ||
		strings.TrimSpace(a.Actor) == "" || strings.TrimSpace(a.Reason) == "" {
		return outboxrepair.ErrIneligible
	}
	switch a.Action {
	case ActionInspect:
		return nil
	case ActionRetry, ActionDispose:
		if strings.TrimSpace(a.DependentOutcome) == "" {
			return outboxrepair.ErrIneligible
		}
		return nil
	default:
		return outboxrepair.ErrIneligible
	}
}

func LoadApproval(cfg Config) (Approval, error) {
	if strings.TrimSpace(cfg.Operator) == "" || strings.TrimSpace(cfg.ApprovalFile) == "" {
		return Approval{}, outboxrepair.ErrIneligible
	}
	f, err := os.Open(cfg.ApprovalFile)
	if err != nil {
		return Approval{}, outboxrepair.ErrIneligible
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		_ = f.Close()
		return Approval{}, outboxrepair.ErrIneligible
	}
	data, err := io.ReadAll(io.LimitReader(f, maxApprovalBytes+1))
	if err := errors.Join(err, f.Close()); err != nil || len(data) == 0 || len(data) > maxApprovalBytes {
		return Approval{}, outboxrepair.ErrIneligible
	}
	var a Approval
	if err := json.Unmarshal(data, &a, json.RejectUnknownMembers(true)); err != nil {
		return Approval{}, outboxrepair.ErrIneligible
	}
	if err := a.Validate(); err != nil || a.Actor != cfg.Operator {
		return Approval{}, outboxrepair.ErrIneligible
	}
	return a, nil
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrAccess
	}
	var ok bool
	if err := pool.QueryRow(ctx, AccessSQL).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrAccess
	}
	return nil
}

func Authorize(ctx context.Context, db RowQuerier, jobID int64, pub outbox.PublishEventV1) error {
	if jobID <= 0 || pub.Destination != contract.Stream {
		return outbox.ErrInvalid
	}
	id, _, err := contract.DecodePublication(pub)
	if err != nil || id.ID != pub.EventID {
		return outbox.ErrInvalid
	}
	var stored []byte
	err = db.QueryRow(ctx, `SELECT binding FROM app.outbox_publication
		WHERE job_id=$1 AND event_id=$2`, jobID, pub.EventID).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return outbox.ErrInvalid
	}
	if err != nil {
		return err
	}
	binding := pub.Binding()
	if !bytes.Equal(stored, binding[:]) {
		return outbox.ErrInvalid
	}
	return nil
}

func HistoryComplete(evidence outboxrepair.Evidence, attempt int, hadAttempt bool, earliest *time.Time) bool {
	if evidence.First != 0 || evidence.Last != 0 {
		if evidence.First != 1 || evidence.Last < evidence.First {
			return false
		}
	}
	if (attempt > 0 || hadAttempt) && (earliest == nil || evidence.Created.After(*earliest)) {
		return false
	}
	return true
}

func Run(ctx context.Context, file string) (Report, error) {
	var cfg Config
	if file == "" || recovery.Load(file, &cfg) != nil {
		return Report{}, recovery.ErrConfig
	}
	a, err := LoadApproval(cfg)
	if err != nil {
		return Report{}, err
	}
	pool, err := postgres.NewWorkerPool(ctx, "invitations", cfg.Postgres)
	if err != nil {
		return Report{}, err
	}
	defer pool.Close()
	if err := CheckAccess(ctx, pool); err != nil {
		return Report{}, err
	}
	var pub outbox.PublishEventV1
	err = pool.QueryRow(ctx, `SELECT args FROM app.river_job
		WHERE id=$1 AND kind=$2 AND queue=$3 AND state=$4 AND attempt=$5`,
		a.JobID, outbox.Kind, outbox.Queue, a.State, a.Attempt).Scan(&pub)
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, outboxrepair.ErrIneligible
	}
	if err != nil {
		return Report{}, err
	}
	if a.EventID != pub.EventID {
		return Report{}, outboxrepair.ErrIneligible
	}
	if err := Authorize(ctx, pool, a.JobID, pub); err != nil {
		if errors.Is(err, outbox.ErrInvalid) {
			return Report{}, outboxrepair.ErrIneligible
		}
		return Report{}, err
	}
	client, err := jetstream.Open(ctx, cfg.JetStream)
	if err != nil {
		return Report{}, err
	}
	evidence, inspectErr := outboxrepair.Inspect(ctx, client.JS, pub)
	drainCtx, stopDrain := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	drainErr := client.Drain(drainCtx)
	stopDrain()
	if inspectErr != nil {
		return Report{}, inspectErr
	}
	if drainErr != nil {
		return Report{}, drainErr
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Report{}, err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	report, err := Record(ctx, tx, a, evidence)
	if err != nil {
		return Report{}, err
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return Report{}, err
	}
	return report, nil
}

func Record(ctx context.Context, tx pgx.Tx, a Approval, evidence outboxrepair.Evidence) (Report, error) {
	if err := a.Validate(); err != nil {
		return Report{}, err
	}
	c, err := outboxrepair.Lock(ctx, tx, a.JobID)
	if errors.Is(err, outbox.ErrInvalid) {
		return Report{}, outboxrepair.ErrIneligible
	}
	if err != nil {
		return Report{}, err
	}
	if a.State != c.State || a.Attempt != c.Attempt || a.EventID != c.Publication.EventID || !c.Matches(evidence) {
		return Report{}, outboxrepair.ErrIneligible
	}
	if err := Authorize(ctx, tx, a.JobID, c.Publication); err != nil {
		if errors.Is(err, outbox.ErrInvalid) {
			return Report{}, outboxrepair.ErrIneligible
		}
		return Report{}, err
	}
	var hadAttempt bool
	var earliest *time.Time
	err = tx.QueryRow(ctx, `SELECT attempted_at IS NOT NULL,
			LEAST(
				created_at,
				attempted_at,
				(SELECT min((e->>'at')::timestamptz) FROM unnest(errors) AS e WHERE e ? 'at')
			)
		FROM app.river_job WHERE id=$1`, a.JobID).Scan(&hadAttempt, &earliest)
	if err != nil {
		return Report{}, err
	}
	complete := HistoryComplete(evidence, c.Attempt, hadAttempt, earliest)

	var priorDisposed, priorAccepted bool
	err = tx.QueryRow(ctx, `SELECT
		EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='dispose'),
		EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND (accepted_seq>0 OR confirmed_metadata))`,
		a.JobID).Scan(&priorDisposed, &priorAccepted)
	if err != nil {
		return Report{}, err
	}
	if priorDisposed {
		return Report{}, outboxrepair.ErrIneligible
	}
	alreadyPublished := priorAccepted || c.Confirmed || evidence.Accepted > 0
	if a.Action == ActionRetry {
		if alreadyPublished {
			return Report{}, outboxrepair.ErrIneligible
		}
		if !complete {
			return Report{}, outboxrepair.ErrHistory
		}
		client, err := enqueue.NewInserter()
		if err != nil {
			return Report{}, err
		}
		if err := c.Retry(ctx, client, evidence); err != nil {
			return Report{}, err
		}
	}

	binding := c.Publication.Binding()
	tag, err := tx.Exec(ctx, `INSERT INTO app.publication_repair
		(approval_id, job_id, event_id, binding, prior_state, attempt, actor, action, reason,
		 dependent_outcome, stream_created_at, first_seq, last_seq, accepted_seq, confirmed_metadata, history_complete)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		ON CONFLICT (approval_id) DO NOTHING`,
		a.ID, a.JobID, a.EventID, binding[:], c.State, c.Attempt, a.Actor, a.Action, a.Reason,
		a.DependentOutcome, evidence.Created, evidence.First, evidence.Last, evidence.Accepted, c.Confirmed, complete)
	if err != nil {
		return Report{}, err
	}
	if tag.RowsAffected() != 1 {
		return Report{}, outboxrepair.ErrIneligible
	}

	eligibleForRetry := !alreadyPublished && complete
	var nextAction string
	switch a.Action {
	case ActionRetry:
		nextAction = NextMonitorRelay
	case ActionDispose:
		nextAction = NextDisposed
	default:
		switch {
		case alreadyPublished:
			nextAction = NextDisposeAndReconcile
		case !complete:
			nextAction = NextEscalateIncompleteHistory
		default:
			nextAction = NextRetryOrDispose
		}
	}
	return Report{
		JobID:             a.JobID,
		Action:            a.Action,
		FirstSeq:          evidence.First,
		LastSeq:           evidence.Last,
		AcceptedSeq:       evidence.Accepted,
		ConfirmedMetadata: c.Confirmed,
		HistoryComplete:   complete,
		EligibleForRetry:  eligibleForRetry,
		NextAction:        nextAction,
	}, nil
}
