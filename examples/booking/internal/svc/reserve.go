package svc

import (
	"context"
	"errors"
	"slices"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrRoomDenied = errors.New("room access denied")
	ErrOccupied   = errors.New("room occupied")
)

type Staff struct {
	ID     uuid.UUID
	Office string
}

const VisibleReservationSQL = `FROM reservations r JOIN office_staff m USING (office)
	WHERE m.customer_id = $1 AND m.office = $2 AND
	((r.customer_id = $1 AND r.room = ANY(m.rooms)) OR r.room = ANY(m.manages))`

func OfficeStaff(ctx context.Context, pool *pgxpool.Pool, customerID uuid.UUID) (Staff, error) {
	member := Staff{ID: customerID}
	err := pool.QueryRow(ctx, "SELECT office FROM office_staff WHERE customer_id = $1", customerID).Scan(&member.Office)
	if err != nil {
		return Staff{}, err
	}
	return member, nil
}

func GetReservation(ctx context.Context, pool *pgxpool.Pool, member Staff, reservationID uuid.UUID) (string, error) {
	var room string
	err := pool.QueryRow(ctx, "SELECT r.room "+VisibleReservationSQL+" AND r.reservation_id = $3",
		member.ID, member.Office, reservationID).Scan(&room)
	return room, err
}

func Reserve(ctx context.Context, pool *pgxpool.Pool, member Staff, key, room string, afterReserve func(context.Context, pgx.Tx, string) error) (string, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	var rooms []string
	err = tx.QueryRow(ctx, `SELECT rooms FROM office_staff
		WHERE customer_id = $1 AND office = $2 FOR UPDATE`, member.ID, member.Office).Scan(&rooms)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrRoomDenied
	}
	if err != nil {
		return "", err
	}
	if !slices.Contains(rooms, room) {
		return "", ErrRoomDenied
	}
	var id, original string
	err = tx.QueryRow(ctx, `SELECT reservation_id, room FROM reservations
		WHERE customer_id = $1 AND office = $2 AND request_key = $3`, member.ID, member.Office, key).Scan(&id, &original)
	if err == nil {
		if !slices.Contains(rooms, original) {
			return "", ErrRoomDenied
		}
		if original != room {
			return "", idempotency.ErrMismatch
		}
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	err = tx.QueryRow(ctx, `INSERT INTO reservations (customer_id, office, request_key, room)
		VALUES ($1, $2, $3, $4) ON CONFLICT (office, room) DO NOTHING RETURNING reservation_id`,
		member.ID, member.Office, key, room).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrOccupied
	}
	if err != nil {
		return "", err
	}
	if afterReserve != nil {
		if err := afterReserve(ctx, tx, id); err != nil {
			return "", err
		}
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return "", err
	}
	return id, nil
}
