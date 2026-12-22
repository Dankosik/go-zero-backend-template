package repaircmd

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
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

func authorized(cfg Config) (Approval, error) {
	var a Approval
	f, err := os.Open(cfg.ApprovalFile)
	if err != nil {
		return Approval{}, repair.ErrIneligible
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		_ = f.Close()
		return Approval{}, repair.ErrIneligible
	}
	err = json.UnmarshalRead(f, &a, json.RejectUnknownMembers(true))
	if err := errors.Join(err, f.Close()); err != nil {
		return Approval{}, repair.ErrIneligible
	}
	id, err := uuid.Parse(a.ID)
	if err != nil || id == uuid.Nil || id.String() != a.ID || a.JobID <= 0 || a.EventID == "" || a.Attempt < 0 ||
		(a.State != "cancelled" && a.State != "discarded") || strings.TrimSpace(a.Actor) == "" ||
		a.Actor != cfg.Operator || strings.TrimSpace(a.Reason) == "" ||
		(a.Action != "inspect" && a.Action != "retry" && a.Action != "dispose") ||
		(a.Action != "inspect" && strings.TrimSpace(a.DependentOutcome) == "") {
		return Approval{}, repair.ErrIneligible
	}
	return a, nil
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
	var pub outbox.PublishEventV1
	err = pool.QueryRow(ctx, `SELECT args FROM app.river_job
		WHERE id=$1 AND kind=$2 AND queue=$3 AND state=$4 AND attempt=$5`,
		a.JobID, outbox.Kind, outbox.Queue, a.State, a.Attempt).Scan(&pub)
	if errors.Is(err, pgx.ErrNoRows) {
		return repair.Evidence{}, repair.ErrIneligible
	}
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
	if err := errors.Join(err, client.Drain(ctx)); err != nil {
		return repair.Evidence{}, err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return repair.Evidence{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if err := Record(ctx, tx, a, evidence); err != nil {
		return repair.Evidence{}, err
	}
	return evidence, tx.Commit(ctx)
}

func Record(ctx context.Context, tx pgx.Tx, a Approval, evidence repair.Evidence) error {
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
