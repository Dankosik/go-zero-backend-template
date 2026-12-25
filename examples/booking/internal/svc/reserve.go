package svc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	OperationReserve     = "booking.reserve"
	acquireTimeout       = 50 * time.Millisecond
	slowAcquireThreshold = 10 * time.Millisecond
	readTimeout          = 450 * time.Millisecond
	writeTimeout         = 1350 * time.Millisecond
	commitReserve        = 550 * time.Millisecond
	WriteReserve         = commitReserve + correlation.CallerReserve
)

func ValidateWriteTimeout(timeoutMillis int64) error {
	if timeoutMillis <= WriteReserve.Milliseconds() {
		return fmt.Errorf("TimeoutMillis must exceed %d for reservation writes", WriteReserve.Milliseconds())
	}
	return nil
}

var (
	ErrRoomDenied = errors.New("room access denied")
	ErrOccupied   = errors.New("room occupied")
)

type Staff struct {
	ID     uuid.UUID
	Office string
}

const visibleReservationSQL = `FROM reservations r JOIN office_staff m USING (office)
	WHERE m.customer_id = $1 AND m.office = $2 AND
	((r.customer_id = $1 AND r.room = ANY(m.rooms)) OR r.room = ANY(m.manages))`

func bookingDB(pool *pgxpool.Pool) postgres.Observer {
	return postgres.Observer{
		Pool:     pool,
		Message:  "booking postgres",
		MapError: mapBookingError,
	}
}

func mapBookingError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, ErrRoomDenied):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: err}
	case errors.Is(err, ErrOccupied):
		return postgres.Result{Outcome: "conflict", Cause: "occupied", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	case errors.Is(err, pgx.ErrNoRows):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: err}
	}
	_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
}

func queryRow[T any](parent context.Context, pool *pgxpool.Pool, sql string, args ...any) (T, error) {
	var zero, value T
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := bookingDB(pool)
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	defer conn.Release()
	start := time.Now()
	err = conn.QueryRow(ctx, sql, args...).Scan(&value)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return zero, err
	}
	return value, nil
}

func OfficeStaff(parent context.Context, pool *pgxpool.Pool, customerID uuid.UUID) (Staff, error) {
	office, err := queryRow[string](parent, pool, "SELECT office FROM office_staff WHERE customer_id = $1", customerID)
	if err != nil {
		return Staff{}, err
	}
	return Staff{ID: customerID, Office: office}, nil
}

func GetReservation(parent context.Context, pool *pgxpool.Pool, member Staff, reservationID uuid.UUID) (string, error) {
	return queryRow[string](parent, pool, "SELECT r.room "+visibleReservationSQL+" AND r.reservation_id = $3",
		member.ID, member.Office, reservationID)
}

func CountReservations(parent context.Context, pool *pgxpool.Pool, member Staff) (int64, error) {
	return queryRow[int64](parent, pool, "SELECT count(*) "+visibleReservationSQL+" AND r.customer_id = $1",
		member.ID, member.Office)
}

type reserveResult struct {
	id      string
	outcome idempotency.Outcome
}

func Reserve(parent context.Context, pool *pgxpool.Pool, member Staff, key, room string, afterReserve func(context.Context, pgx.Tx, string) error) (string, error) {
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()
	db := bookingDB(pool)
	conn, err := db.Acquire(work, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return "", err
	}
	defer conn.Release()
	res, err := postgres.Write(op, conn, commitReserve, db, func(ctx context.Context, tx pgx.Tx) (reserveResult, bool, error) {
		var rooms []string
		err := tx.QueryRow(ctx, `SELECT rooms FROM office_staff
			WHERE customer_id = $1 AND office = $2 FOR UPDATE`, member.ID, member.Office).Scan(&rooms)
		if errors.Is(err, pgx.ErrNoRows) {
			return reserveResult{}, false, ErrRoomDenied
		}
		if err != nil {
			return reserveResult{}, false, err
		}
		if !slices.Contains(rooms, room) {
			return reserveResult{}, false, ErrRoomDenied
		}
		var id, original string
		err = tx.QueryRow(ctx, `SELECT reservation_id, room FROM reservations
			WHERE customer_id = $1 AND office = $2 AND request_key = $3`, member.ID, member.Office, key).Scan(&id, &original)
		if err == nil {
			if !slices.Contains(rooms, original) {
				return reserveResult{}, false, ErrRoomDenied
			}
			if original != room {
				return reserveResult{}, false, idempotency.ErrMismatch
			}
			return reserveResult{id: id, outcome: idempotency.OutcomeReplayed}, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return reserveResult{}, false, err
		}
		err = tx.QueryRow(ctx, `INSERT INTO reservations (customer_id, office, request_key, room)
			VALUES ($1, $2, $3, $4) ON CONFLICT (office, room) DO NOTHING RETURNING reservation_id`,
			member.ID, member.Office, key, room).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return reserveResult{}, false, ErrOccupied
		}
		if err != nil {
			return reserveResult{}, false, err
		}
		if afterReserve != nil {
			if err := afterReserve(ctx, tx, id); err != nil {
				return reserveResult{}, false, err
			}
		}
		return reserveResult{id: id, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		recordReserveOutcome(parent, err)
		return "", err
	}
	idempotency.RecordOutcome(parent, OperationReserve, res.outcome)
	return res.id, nil
}

func recordReserveOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		idempotency.RecordOutcome(ctx, OperationReserve, idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		idempotency.RecordOutcome(ctx, OperationReserve, idempotency.OutcomeMismatch)
	case errors.Is(err, ErrRoomDenied):
		idempotency.RecordOutcome(ctx, OperationReserve, idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, OperationReserve, idempotency.OutcomeAborted)
	}
}
