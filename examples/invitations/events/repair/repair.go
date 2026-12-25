package repair

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime/strict"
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
	JobID             int64     `json:"job_id"`
	Action            string    `json:"action"`
	StreamCreatedAt   time.Time `json:"stream_created_at"`
	FirstSeq          uint64    `json:"first_seq"`
	LastSeq           uint64    `json:"last_seq"`
	AcceptedSeq       uint64    `json:"accepted_seq"`
	ConfirmedMetadata bool      `json:"confirmed_metadata"`
	HistoryComplete   bool      `json:"history_complete"`
	EligibleForRetry  bool      `json:"eligible_for_retry"`
	NextAction        string    `json:"next_action"`
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (a Approval) Validate() error {
	if !strict.ValidUUID(a.ID) || !event.ValidID(a.EventID) {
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
	return recovery.LoadApproval(cfg.ApprovalFile, cfg.Operator, func(a Approval) string { return a.Actor }, Approval.Validate)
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
	if evidence.Created.IsZero() {
		return false
	}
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

func earliestJobTime(job *rivertype.JobRow) *time.Time {
	var earliest *time.Time
	consider := func(t time.Time) {
		if !t.IsZero() && (earliest == nil || t.Before(*earliest)) {
			earliest = new(t)
		}
	}
	consider(job.CreatedAt)
	if job.AttemptedAt != nil {
		consider(*job.AttemptedAt)
	}
	for _, e := range job.Errors {
		consider(e.At)
	}
	return earliest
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
	pub, err := outboxrepair.LoadPublication(ctx, pool, a.JobID, a.State, a.Attempt)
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

type repairContext struct {
	target           outboxrepair.Case
	client           *river.Client[pgx.Tx]
	complete         bool
	alreadyPublished bool
}

func loadRepairContext(ctx context.Context, tx pgx.Tx, a Approval, evidence outboxrepair.Evidence) (repairContext, error) {
	if err := a.Validate(); err != nil {
		return repairContext{}, err
	}
	c, err := outboxrepair.Lock(ctx, tx, a.JobID)
	if errors.Is(err, outbox.ErrInvalid) {
		return repairContext{}, outboxrepair.ErrIneligible
	}
	if err != nil {
		return repairContext{}, err
	}
	if a.State != c.State || a.Attempt != c.Attempt || a.EventID != c.Publication.EventID || !c.Matches(evidence) {
		return repairContext{}, outboxrepair.ErrIneligible
	}
	if err := Authorize(ctx, tx, a.JobID, c.Publication); err != nil {
		if errors.Is(err, outbox.ErrInvalid) {
			return repairContext{}, outboxrepair.ErrIneligible
		}
		return repairContext{}, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return repairContext{}, err
	}
	job, err := client.JobGetTx(ctx, tx, a.JobID)
	if err != nil {
		return repairContext{}, err
	}
	complete := HistoryComplete(evidence, c.Attempt, job.AttemptedAt != nil, earliestJobTime(job))

	var priorDisposed, priorAccepted bool
	err = tx.QueryRow(ctx, `SELECT
		EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='dispose'),
		EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND (accepted_seq>0 OR confirmed_metadata))`,
		a.JobID).Scan(&priorDisposed, &priorAccepted)
	if err != nil {
		return repairContext{}, err
	}
	if priorDisposed {
		return repairContext{}, outboxrepair.ErrIneligible
	}
	return repairContext{
		target:           c,
		client:           client,
		complete:         complete,
		alreadyPublished: priorAccepted || c.Confirmed || evidence.Accepted > 0,
	}, nil
}

func nextRepairAction(action string, alreadyPublished, complete bool) string {
	switch action {
	case ActionRetry:
		return NextMonitorRelay
	case ActionDispose:
		return NextDisposed
	default:
		switch {
		case alreadyPublished:
			return NextDisposeAndReconcile
		case !complete:
			return NextEscalateIncompleteHistory
		default:
			return NextRetryOrDispose
		}
	}
}

func Record(ctx context.Context, tx pgx.Tx, a Approval, evidence outboxrepair.Evidence) (Report, error) {
	rc, err := loadRepairContext(ctx, tx, a, evidence)
	if err != nil {
		return Report{}, err
	}
	if a.Action == ActionRetry {
		if rc.alreadyPublished {
			return Report{}, outboxrepair.ErrIneligible
		}
		if !rc.complete {
			return Report{}, outboxrepair.ErrHistory
		}
		if err := rc.target.Retry(ctx, rc.client, evidence); err != nil {
			return Report{}, err
		}
	}

	binding := rc.target.Publication.Binding()
	tag, err := tx.Exec(ctx, `INSERT INTO app.publication_repair
		(approval_id, job_id, event_id, binding, prior_state, attempt, actor, action, reason,
		 dependent_outcome, stream_created_at, first_seq, last_seq, accepted_seq, confirmed_metadata, history_complete)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		ON CONFLICT (approval_id) DO NOTHING`,
		a.ID, a.JobID, a.EventID, binding[:], rc.target.State, rc.target.Attempt, a.Actor, a.Action, a.Reason,
		a.DependentOutcome, evidence.Created, evidence.First, evidence.Last, evidence.Accepted, rc.target.Confirmed, rc.complete)
	if err != nil {
		return Report{}, err
	}
	if tag.RowsAffected() != 1 {
		return Report{}, outboxrepair.ErrIneligible
	}

	nextAction := nextRepairAction(a.Action, rc.alreadyPublished, rc.complete)
	return Report{
		JobID:             a.JobID,
		Action:            a.Action,
		StreamCreatedAt:   evidence.Created,
		FirstSeq:          evidence.First,
		LastSeq:           evidence.Last,
		AcceptedSeq:       evidence.Accepted,
		ConfirmedMetadata: rc.target.Confirmed,
		HistoryComplete:   rc.complete,
		EligibleForRetry:  nextAction == NextRetryOrDispose,
		NextAction:        nextAction,
	}, nil
}
