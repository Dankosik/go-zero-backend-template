package redrive

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

var (
	ErrUnavailable = errors.New("recovery_unavailable")
	ErrRolledBack  = errors.New("redrive_rolled_back")
)

type Handler struct {
	Apply func(context.Context, pgx.Tx, inbox.Delivery) error
	Match func(context.Context, pgx.Tx, inbox.Delivery) (bool, error)
}

type State string

const (
	StateInvestigating     State = "investigating"
	StateRedriveRequested  State = "redrive_requested"
	StateOutcomeUnknown    State = "outcome_unknown"
	StateResolvedRedriven  State = "resolved_redriven"
	StateResolvedDiscarded State = "resolved_discarded"
)

type recoveryResult string

const (
	inspected      recoveryResult = "inspected"
	refused        recoveryResult = "refused"
	discarded      recoveryResult = "discarded"
	started        recoveryResult = "started"
	applied        recoveryResult = "applied"
	rolledBack     recoveryResult = "rolled_back"
	outcomeUnknown recoveryResult = "outcome_unknown"
	conflict       recoveryResult = "conflict"
	verified       recoveryResult = "verified"
	absent         recoveryResult = "absent"
)

type Report struct {
	CaseID    string       `json:"CaseID"`
	State     State        `json:"State"`
	Failure   inbox.Reason `json:"Failure"`
	EventID   string       `json:"EventID"`
	AttemptID string       `json:"AttemptID"`
	Starts    int64        `json:"Starts"`
	Budget    int64        `json:"Budget"`
}

func Run(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	if err := a.Validate(); err != nil {
		return Report{}, err
	}
	if pool == nil {
		return Report{}, ErrUnavailable
	}
	if a.Action == ActionRedrive && h.Apply == nil {
		return Report{}, ErrUnavailable
	}
	if (a.Action == ActionRedrive || a.Action == ActionReconcile) && h.Match == nil {
		return Report{}, ErrUnavailable
	}
	var report Report
	var result recoveryResult
	err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		current, err := lock(ctx, tx, a)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT count(*),coalesce(min(budget),0) FROM app.inbox_recovery
			WHERE quarantine_id=$1 AND action='redrive' AND result<>'refused'`, a.CaseID).Scan(&current.Starts, &current.Budget)
		if err != nil {
			return err
		}
		report, result, err = current.decide(ctx, tx, a, h)
		if err != nil {
			return err
		}
		return recordDecision(ctx, tx, a, result)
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
	switch result {
	case refused:
		return Report{}, ErrDenied
	case started:
		return executeRedrive(ctx, pool, a, h, report)
	default:
		return report, nil
	}
}

func recordDecision(ctx context.Context, tx pgx.Tx, a Approval, result recoveryResult) error {
	attemptID := a.AttemptID
	if a.Action == ActionRedrive {
		attemptID = a.ID
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox_recovery
		(decision_id,quarantine_id,action,actor,reason,dependents,budget,attempt_id,result,finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,NULLIF($8,'')::uuid,$9,
			CASE WHEN $9='started' THEN NULL ELSE clock_timestamp() END)
		ON CONFLICT (decision_id) DO NOTHING`,
		a.ID, a.CaseID, a.Action, a.Actor, a.Reason, a.Dependents, a.Budget, attemptID, result)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrDenied
	}
	return nil
}

func executeRedrive(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler, admitted Report) (Report, error) {
	var completed Report
	err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		current, err := lock(ctx, tx, a)
		if err != nil {
			return err
		}
		if current.State != StateRedriveRequested || current.AttemptID != a.ID {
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
		completed, err = admitted.finish(ctx, tx, StateResolvedRedriven, applied)
		return err
	})
	if err == nil {
		return completed, nil
	}
	if errors.Is(err, ErrDenied) {
		return Report{}, ErrDenied
	}
	state, result, outcome := StateInvestigating, rolledBack, ErrRolledBack
	if errors.Is(err, inbox.ErrUncertain) {
		state, result, outcome = StateOutcomeUnknown, outcomeUnknown, inbox.ErrUncertain
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	err = inbox.Transact(cleanup, pool, func(tx pgx.Tx) error {
		_, err := admitted.finish(cleanup, tx, state, result)
		return err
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

func (r Report) decide(ctx context.Context, tx pgx.Tx, a Approval, h Handler) (Report, recoveryResult, error) {
	switch a.Action {
	case ActionInspect:
		return r, inspected, nil
	case ActionDiscard:
		if r.State != StateInvestigating {
			return r, refused, nil
		}
		next, err := r.transition(ctx, tx, StateResolvedDiscarded, r.AttemptID)
		return next, discarded, err
	case ActionRedrive:
		return r.requestRedrive(ctx, tx, a, h)
	case ActionReconcile:
		return r.reconcile(ctx, tx, a, h)
	default:
		return Report{}, "", ErrDenied
	}
}

func (r Report) requestRedrive(ctx context.Context, tx pgx.Tx, a Approval, h Handler) (Report, recoveryResult, error) {
	if r.State != StateInvestigating || r.Starts >= a.Budget || (r.Starts > 0 && a.Budget != r.Budget) {
		return r, refused, nil
	}
	if r.Failure != inbox.Missing && r.Failure != inbox.Exhausted && r.Failure != inbox.Incompatible {
		return r, refused, nil
	}
	d, err := r.original(ctx, tx, a)
	if err == nil {
		_, err = h.Match(ctx, tx, d)
	}
	if errors.Is(err, inbox.ErrInvalid) || errors.Is(err, inbox.ErrConflict) || errors.Is(err, inbox.ErrIncompatible) {
		return r, refused, nil
	}
	if err != nil {
		return Report{}, "", err
	}
	next, err := r.transition(ctx, tx, StateRedriveRequested, a.ID)
	if err != nil {
		return Report{}, "", err
	}
	next.Starts++
	next.Budget = a.Budget
	return next, started, nil
}

func (r Report) reconcile(ctx context.Context, tx pgx.Tx, a Approval, h Handler) (Report, recoveryResult, error) {
	if r.AttemptID != a.AttemptID || (r.State != StateRedriveRequested && r.State != StateOutcomeUnknown && r.State != StateResolvedRedriven) {
		return r, refused, nil
	}
	var recorded bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.inbox_recovery
		WHERE quarantine_id=$1 AND decision_id=$2 AND action='redrive'
		AND (($3='redrive_requested' AND result='started')
			OR ($3='outcome_unknown' AND result='outcome_unknown')
			OR ($3='resolved_redriven' AND result IN ('verified','applied'))))`,
		a.CaseID, a.AttemptID, r.State).Scan(&recorded)
	if err != nil {
		return Report{}, "", err
	}
	if !recorded {
		return Report{}, "", inbox.ErrUncertain
	}
	d, err := r.original(ctx, tx, a)
	if err != nil {
		return Report{}, "", err
	}
	matched, err := h.Match(ctx, tx, d)
	if errors.Is(err, inbox.ErrConflict) && r.State != StateResolvedRedriven {
		next, err := r.finish(ctx, tx, StateInvestigating, conflict)
		return next, refused, err
	}
	if err != nil {
		return Report{}, "", err
	}
	if r.State == StateResolvedRedriven {
		if !matched {
			return Report{}, "", inbox.ErrUncertain
		}
		return r, verified, nil
	}
	if matched {
		next, err := r.finish(ctx, tx, StateResolvedRedriven, verified)
		return next, verified, err
	}
	next, err := r.finish(ctx, tx, StateInvestigating, absent)
	return next, absent, err
}

func (r Report) transition(ctx context.Context, tx pgx.Tx, state State, attemptID string) (Report, error) {
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine SET resolution_state=$1, redrive_id=NULLIF($2,'')::uuid
		WHERE quarantine_id=$3 AND resolution_state=$4 AND coalesce(redrive_id::text,'')=$5`,
		state, attemptID, r.CaseID, r.State, r.AttemptID)
	if err != nil {
		return Report{}, err
	}
	if tag.RowsAffected() != 1 {
		return Report{}, ErrRolledBack
	}
	r.State, r.AttemptID = state, attemptID
	return r, nil
}

func (r Report) finish(ctx context.Context, tx pgx.Tx, state State, result recoveryResult) (Report, error) {
	next, err := r.transition(ctx, tx, state, r.AttemptID)
	if err != nil {
		return Report{}, err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_recovery SET result=$1,
		finished_at=CASE WHEN $1='outcome_unknown' THEN NULL ELSE clock_timestamp() END
		WHERE decision_id=$2 AND quarantine_id=$3 AND action='redrive' AND result IN ('started','outcome_unknown')`,
		result, r.AttemptID, r.CaseID)
	if err != nil {
		return Report{}, err
	}
	if tag.RowsAffected() != 1 {
		return Report{}, ErrRolledBack
	}
	return next, nil
}
