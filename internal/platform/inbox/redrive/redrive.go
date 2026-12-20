package redrive

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrUnavailable = errors.New("recovery_unavailable")
	ErrRolledBack  = errors.New("redrive_rolled_back")
)

type Handler struct {
	Apply func(context.Context, pgx.Tx, inbox.Delivery) error
	Match func(context.Context, pgx.Tx, inbox.Delivery) (bool, error)
}

type Report struct {
	CaseID    string
	State     string
	Failure   inbox.Reason
	EventID   string
	AttemptID string
	Starts    int64
	Budget    int64
}

func Run(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	if err := a.Validate(); err != nil {
		return Report{}, err
	}
	if (a.Action == "redrive" && h.Apply == nil) || ((a.Action == "redrive" || a.Action == "reconcile") && h.Match == nil) {
		return Report{}, ErrUnavailable
	}
	var report Report
	var refused bool
	err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		report, err = lock(ctx, tx, a)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT count(*),coalesce(min(budget),0) FROM app.inbox_recovery
			WHERE quarantine_id=$1 AND action='redrive' AND result<>'refused'`, a.CaseID).Scan(&report.Starts, &report.Budget)
		if err != nil {
			return err
		}
		result, err := report.decide(ctx, tx, a, h)
		if err != nil {
			return err
		}
		refused = result == "refused"
		if a.Action == "redrive" {
			a.AttemptID = a.ID
		}
		tag, err := tx.Exec(ctx, `INSERT INTO app.inbox_recovery
			(decision_id,quarantine_id,action,actor,reason,dependents,budget,attempt_id,result,finished_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,NULLIF($8,'')::uuid,$9,
				CASE WHEN $9='started' THEN NULL ELSE clock_timestamp() END)
			ON CONFLICT (decision_id) DO NOTHING`,
			a.ID, a.CaseID, a.Action, a.Actor, a.Reason, a.Dependents, a.Budget, a.AttemptID, result)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrDenied
		}
		return nil
	})
	if err != nil {
		switch {
		case errors.Is(err, inbox.ErrUncertain):
			return Report{}, inbox.ErrUncertain
		case errors.Is(err, ErrDenied), errors.Is(err, pgx.ErrNoRows):
			return Report{}, ErrDenied
		default:
			return Report{}, ErrUnavailable
		}
	}
	if refused {
		return Report{}, ErrDenied
	}
	if a.Action != "redrive" {
		return report, nil
	}
	err = inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		current, err := lock(ctx, tx, a)
		if err != nil {
			return err
		}
		if current.State != "redrive_requested" || current.AttemptID != a.ID {
			return ErrDenied
		}
		d, err := current.original(ctx, tx, a)
		if err != nil {
			return err
		}
		if err := h.Apply(ctx, tx, d); err != nil {
			return err
		}
		matched, err := h.Match(ctx, tx, d)
		if err != nil {
			return err
		}
		if !matched {
			return ErrRolledBack
		}
		return current.finish(ctx, tx, "resolved_redriven", "applied")
	})
	if err == nil {
		report.State = "resolved_redriven"
		return report, nil
	}
	if errors.Is(err, ErrDenied) {
		return Report{}, ErrDenied
	}
	state, result, outcome := "investigating", "rolled_back", ErrRolledBack
	if errors.Is(err, inbox.ErrUncertain) {
		state, result, outcome = "outcome_unknown", "outcome_unknown", inbox.ErrUncertain
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	err = inbox.Transact(cleanup, pool, func(tx pgx.Tx) error {
		return report.finish(cleanup, tx, state, result)
	})
	if err != nil {
		return Report{}, inbox.ErrUncertain
	}
	return Report{}, outcome
}

func lock(ctx context.Context, tx pgx.Tx, a Approval) (Report, error) {
	r := Report{CaseID: a.CaseID}
	err := tx.QueryRow(ctx, `SELECT resolution_state, failure_code, coalesce(event_id::text,''), coalesce(redrive_id::text,'')
		FROM app.inbox_quarantine WHERE quarantine_id=$1 AND logical_consumer=$2 FOR UPDATE`, a.CaseID, a.Consumer).
		Scan(&r.State, &r.Failure, &r.EventID, &r.AttemptID)
	return r, err
}

func (r Report) original(ctx context.Context, tx pgx.Tx, a Approval) (inbox.Delivery, error) {
	d := inbox.Delivery{LogicalConsumer: a.Consumer}
	var raw []byte
	var digest string
	err := tx.QueryRow(ctx, `SELECT stream,stream_generation,stream_sequence,subject,original_headers,original_payload,payload_sha256
		FROM app.inbox_quarantine WHERE quarantine_id=$1`, r.CaseID).
		Scan(&d.Stream, &d.Generation, &d.Sequence, &d.Message.Subject, &raw, &d.Message.Data, &digest)
	if err != nil {
		return inbox.Delivery{}, err
	}
	d.Message.Header, err = event.UnmarshalHeader(raw)
	if err != nil {
		return inbox.Delivery{}, inbox.ErrInvalid
	}
	id, err := event.Parse(d.Message)
	if err != nil || id.ID != r.EventID || id.SHA256 != digest {
		return inbox.Delivery{}, inbox.ErrInvalid
	}
	return d, nil
}

func (r *Report) decide(ctx context.Context, tx pgx.Tx, a Approval, h Handler) (string, error) {
	switch a.Action {
	case "inspect":
		return "inspected", nil
	case "discard":
		if r.State != "investigating" {
			return "refused", nil
		}
		return "discarded", r.transition(ctx, tx, "resolved_discarded", r.AttemptID)
	case "redrive":
		if r.State != "investigating" || r.Starts >= a.Budget || (r.Starts > 0 && a.Budget != r.Budget) ||
			(r.Failure != inbox.Missing && r.Failure != inbox.Exhausted && r.Failure != inbox.Incompatible) {
			return "refused", nil
		}
		d, err := r.original(ctx, tx, a)
		if err == nil {
			_, err = h.Match(ctx, tx, d)
		}
		if errors.Is(err, inbox.ErrInvalid) || errors.Is(err, inbox.ErrConflict) || errors.Is(err, inbox.ErrIncompatible) {
			return "refused", nil
		}
		if err != nil {
			return "", err
		}
		r.Starts++
		r.Budget = a.Budget
		return "started", r.transition(ctx, tx, "redrive_requested", a.ID)
	case "reconcile":
		if r.AttemptID != a.AttemptID || (r.State != "redrive_requested" && r.State != "outcome_unknown" && r.State != "resolved_redriven") {
			return "refused", nil
		}
		var recorded bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.inbox_recovery
			WHERE quarantine_id=$1 AND decision_id=$2 AND action='redrive'
			AND (($3='redrive_requested' AND result='started')
				OR ($3='outcome_unknown' AND result='outcome_unknown')
				OR ($3='resolved_redriven' AND result IN ('verified','applied'))))`,
			a.CaseID, a.AttemptID, r.State).Scan(&recorded)
		if err != nil {
			return "", err
		}
		if !recorded {
			return "", inbox.ErrUncertain
		}
		d, err := r.original(ctx, tx, a)
		if err != nil {
			return "", err
		}
		matched, err := h.Match(ctx, tx, d)
		if errors.Is(err, inbox.ErrConflict) && r.State != "resolved_redriven" {
			return "refused", r.finish(ctx, tx, "investigating", "conflict")
		}
		if err != nil {
			return "", err
		}
		if r.State == "resolved_redriven" {
			if !matched {
				return "", inbox.ErrUncertain
			}
			return "verified", nil
		}
		if matched {
			return "verified", r.finish(ctx, tx, "resolved_redriven", "verified")
		}
		return "absent", r.finish(ctx, tx, "investigating", "absent")
	}
	return "", ErrDenied
}

func (r *Report) transition(ctx context.Context, tx pgx.Tx, state, attemptID string) error {
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine SET resolution_state=$1, redrive_id=NULLIF($2,'')::uuid
		WHERE quarantine_id=$3 AND resolution_state=$4 AND coalesce(redrive_id::text,'')=$5`,
		state, attemptID, r.CaseID, r.State, r.AttemptID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrRolledBack
	}
	r.State, r.AttemptID = state, attemptID
	return nil
}

func (r *Report) finish(ctx context.Context, tx pgx.Tx, state, result string) error {
	if err := r.transition(ctx, tx, state, r.AttemptID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_recovery SET result=$1,
		finished_at=CASE WHEN $1='outcome_unknown' THEN NULL ELSE clock_timestamp() END
		WHERE decision_id=$2 AND quarantine_id=$3 AND action='redrive' AND result IN ('started','outcome_unknown')`,
		result, r.AttemptID, r.CaseID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrRolledBack
	}
	return nil
}
