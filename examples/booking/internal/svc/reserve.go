package svc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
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

func OfficeStaff(parent context.Context, pool *pgxpool.Pool, customerID uuid.UUID) (Staff, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := bookingDB(pool)
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return Staff{}, err
	}
	defer conn.Release()
	start := time.Now()
	member := Staff{ID: customerID}
	err = conn.QueryRow(ctx, "SELECT office FROM office_staff WHERE customer_id = $1", customerID).Scan(&member.Office)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return Staff{}, err
	}
	return member, nil
}

func GetReservation(parent context.Context, pool *pgxpool.Pool, member Staff, reservationID uuid.UUID) (string, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := bookingDB(pool)
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return "", err
	}
	defer conn.Release()
	start := time.Now()
	var room string
	err = conn.QueryRow(ctx, "SELECT r.room "+visibleReservationSQL+" AND r.reservation_id = $3",
		member.ID, member.Office, reservationID).Scan(&room)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return "", err
	}
	return room, nil
}

func CountReservations(parent context.Context, pool *pgxpool.Pool, member Staff) (int64, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := bookingDB(pool)
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	start := time.Now()
	var count int64
	err = conn.QueryRow(ctx, "SELECT count(*) "+visibleReservationSQL+" AND r.customer_id = $1",
		member.ID, member.Office).Scan(&count)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return 0, err
	}
	return count, nil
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
	return postgres.Write(op, conn, commitReserve, db.Report, func(ctx context.Context, tx pgx.Tx) (string, bool, error) {
		var rooms []string
		err := tx.QueryRow(ctx, `SELECT rooms FROM office_staff
			WHERE customer_id = $1 AND office = $2 FOR UPDATE`, member.ID, member.Office).Scan(&rooms)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, ErrRoomDenied
		}
		if err != nil {
			return "", false, err
		}
		if !slices.Contains(rooms, room) {
			return "", false, ErrRoomDenied
		}
		var id, original string
		err = tx.QueryRow(ctx, `SELECT reservation_id, room FROM reservations
			WHERE customer_id = $1 AND office = $2 AND request_key = $3`, member.ID, member.Office, key).Scan(&id, &original)
		if err == nil {
			if !slices.Contains(rooms, original) {
				return "", false, ErrRoomDenied
			}
			if original != room {
				return "", false, idempotency.ErrMismatch
			}
			return id, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", false, err
		}
		err = tx.QueryRow(ctx, `INSERT INTO reservations (customer_id, office, request_key, room)
			VALUES ($1, $2, $3, $4) ON CONFLICT (office, room) DO NOTHING RETURNING reservation_id`,
			member.ID, member.Office, key, room).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, ErrOccupied
		}
		if err != nil {
			return "", false, err
		}
		if afterReserve != nil {
			if err := afterReserve(ctx, tx, id); err != nil {
				return "", false, err
			}
		}
		return id, true, nil
	})
}
