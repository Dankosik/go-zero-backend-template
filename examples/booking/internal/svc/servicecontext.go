package svc

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

type EnqueueTx = func(context.Context, pgx.Tx, string) error

type Reservations struct {
	Pool    *pgxpool.Pool
	enqueue EnqueueTx
}

type Delivery struct {
	Attach func(*proc.Scope, *pgxpool.Pool) (EnqueueTx, error)
}

func NewReservations(extra *proc.Scope, pool *pgxpool.Pool, delivery *Delivery) (Reservations, error) {
	if pool == nil {
		return Reservations{}, proc.ErrRegistration
	}
	if delivery == nil {
		return Reservations{Pool: pool}, nil
	}
	if delivery.Attach == nil {
		return Reservations{}, proc.ErrRegistration
	}
	enqueue, err := delivery.Attach(extra, pool)
	if err != nil {
		return Reservations{}, err
	}
	if enqueue == nil {
		return Reservations{}, proc.ErrRegistration
	}
	return Reservations{Pool: pool, enqueue: enqueue}, nil
}

func (s Reservations) CheckSchema(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, "EXPLAIN "+insertReservationSQL, nil, nil, nil, nil)
	return targetAccessError(err)
}

func (s Reservations) CheckAccess(ctx context.Context) error {
	if _, err := s.Pool.Exec(ctx, ReservationProjection+" FOR UPDATE OF m"); err != nil {
		return targetAccessError(err)
	}
	return targetAccessError(postgres.CheckPredicate(ctx, s.Pool, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('reservations', 'INSERT')`))
}

func targetAccessError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case pgerrcode.InsufficientPrivilege, pgerrcode.InvalidColumnReference, pgerrcode.UndefinedColumn, pgerrcode.UndefinedObject, pgerrcode.UndefinedFunction, pgerrcode.UndefinedTable:
			return postgres.ErrTarget
		}
	}
	return err
}

type ServiceContext struct {
	Reservations
	MaxBytes int64
	Customer func(context.Context) (uuid.UUID, error)
}

func CustomerID(parent context.Context, pool *pgxpool.Pool, issuer, subject string) (uuid.UUID, error) {
	return queryRow[uuid.UUID](parent, pool, "SELECT account_id FROM customers WHERE issuer = $1 AND subject = $2", issuer, subject)
}

const ReservationProjection = `SELECT c.account_id, c.issuer, c.subject,
	m.customer_id, m.office, m.rooms, m.manages,
	r.reservation_id, r.customer_id, r.office, r.room, r.request_key
	FROM customers c CROSS JOIN office_staff m CROSS JOIN reservations r LIMIT 0`
