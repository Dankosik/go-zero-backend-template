package repaircmd

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime/strict"
)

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

func (a Approval) validate() error {
	if !strict.ValidUUID(a.ID) || a.JobID <= 0 || a.EventID == "" || a.Attempt < 0 {
		return repair.ErrIneligible
	}
	if (a.State != "cancelled" && a.State != "discarded") ||
		strings.TrimSpace(a.Actor) == "" || strings.TrimSpace(a.Reason) == "" {
		return repair.ErrIneligible
	}
	switch a.Action {
	case "inspect":
		return nil
	case "retry", "dispose":
		if strings.TrimSpace(a.DependentOutcome) == "" {
			return repair.ErrIneligible
		}
		return nil
	default:
		return repair.ErrIneligible
	}
}

func authorized(cfg Config) (Approval, error) {
	a, err := recovery.LoadApproval(cfg.ApprovalFile, cfg.Operator, func(a Approval) string { return a.Actor }, Approval.validate)
	if errors.Is(err, recovery.ErrApproval) {
		return Approval{}, repair.ErrIneligible
	}
	return a, err
}

func Run(ctx context.Context, file string) (repair.Evidence, error) {
	var cfg Config
	if err := recovery.Load(file, &cfg); err != nil {
		return repair.Evidence{}, err
	}
	a, err := authorized(cfg)
	if err != nil {
		return repair.Evidence{}, err
	}
	pool, err := postgres.NewWorkerPool(ctx, "orders", cfg.Postgres)
	if err != nil {
		return repair.Evidence{}, err
	}
	defer pool.Close()
	pub, err := repair.LoadPublication(ctx, pool, a.JobID, a.State, a.Attempt)
	if err != nil {
		return repair.Evidence{}, err
	}
	if a.EventID != pub.EventID {
		return repair.Evidence{}, repair.ErrIneligible
	}
	if err := obligation.Check(ctx, pool, a.JobID, pub); err != nil {
		if errors.Is(err, obligation.ErrInvalid) {
			return repair.Evidence{}, repair.ErrIneligible
		}
		return repair.Evidence{}, err
	}
	client, err := jetstream.Open(ctx, cfg.JetStream)
	if err != nil {
		return repair.Evidence{}, err
	}
	evidence, err := repair.Inspect(ctx, client.JS, pub)
	drain, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	drainErr := client.Drain(drain)
	done()
	if err := errors.Join(err, drainErr); err != nil {
		return repair.Evidence{}, err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return repair.Evidence{}, err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if err := Record(ctx, tx, a, evidence); err != nil {
		return repair.Evidence{}, err
	}
	return evidence, postgres.Commit(ctx, tx)
}

func Record(ctx context.Context, tx pgx.Tx, a Approval, evidence repair.Evidence) error {
	if tx == nil {
		return repair.ErrIneligible
	}
	if err := a.validate(); err != nil {
		return err
	}
	c, err := repair.Lock(ctx, tx, a.JobID)
	if errors.Is(err, outbox.ErrInvalid) {
		return repair.ErrIneligible
	}
	if err != nil {
		return err
	}
	if a.State != c.State || a.Attempt != c.Attempt || a.EventID != c.Publication.EventID || !c.Matches(evidence) {
		return repair.ErrIneligible
	}
	if err := obligation.Check(ctx, tx, a.JobID, c.Publication); err != nil {
		if errors.Is(err, obligation.ErrInvalid) {
			return repair.ErrIneligible
		}
		return err
	}
	var blocked bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.publication_repair
		WHERE job_id=$1 AND (action='dispose' OR ($2 AND (accepted_seq>0 OR confirmed_metadata))))`,
		a.JobID, a.Action == "retry").Scan(&blocked)
	if err != nil {
		return err
	}
	if blocked {
		return repair.ErrIneligible
	}
	if a.Action == "retry" {
		client, err := enqueue.NewInserter()
		if err != nil {
			return err
		}
		if err := c.Retry(ctx, client, evidence); err != nil {
			return err
		}
	}
	binding := c.Publication.Binding()
	_, err = tx.Exec(ctx, `INSERT INTO app.publication_repair
		(approval_id, job_id, event_id, binding, prior_state, attempt, actor, action, reason,
		 dependent_outcome, stream_created_at, first_seq, last_seq, accepted_seq, confirmed_metadata)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		a.ID, a.JobID, a.EventID, binding[:], c.State, c.Attempt, a.Actor, a.Action, a.Reason,
		a.DependentOutcome, evidence.Created, evidence.First, evidence.Last, evidence.Accepted, c.Confirmed)
	return err
}
