package svc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

type Delivery struct {
	AccessSQL string
	Enqueue   func(context.Context, pgx.Tx, string) error
}

func (d *Delivery) Validate() error {
	if d != nil && (d.AccessSQL == "" || d.Enqueue == nil) {
		return errors.New("booking delivery requires AccessSQL and Enqueue")
	}
	return nil
}

func CheckReservationAccess(ctx context.Context, pool *pgxpool.Pool, accessSQL string) error {
	if _, err := pool.Exec(ctx, ReservationProjection+" FOR UPDATE OF m"); err != nil {
		return targetAccessError(err)
	}
	if accessSQL != "" {
		var ok bool
		if err := pool.QueryRow(ctx, accessSQL).Scan(&ok); err != nil {
			return targetAccessError(err)
		}
		if !ok {
			return postgres.ErrTarget
		}
	}
	return nil
}

func targetAccessError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedColumn, pgerrcode.UndefinedObject, pgerrcode.UndefinedFunction, pgerrcode.UndefinedTable:
			return fmt.Errorf("%w: %w", postgres.ErrTarget, err)
		}
	}
	return err
}

type ServiceContext struct {
	Pool         *pgxpool.Pool
	MaxBytes     int64
	Customer     func(context.Context) (uuid.UUID, error)
	AfterReserve func(context.Context, pgx.Tx, string) error
}

func CustomerID(parent context.Context, pool *pgxpool.Pool, issuer, subject string) (uuid.UUID, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := bookingDB(pool)
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return uuid.Nil, err
	}
	defer conn.Release()
	start := time.Now()
	var id uuid.UUID
	err = conn.QueryRow(ctx, "SELECT account_id FROM customers WHERE issuer = $1 AND subject = $2", issuer, subject).Scan(&id)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

const ReservationProjection = `SELECT c.account_id, c.issuer, c.subject,
	m.customer_id, m.office, m.rooms, m.manages,
	r.reservation_id, r.customer_id, r.office, r.room, r.request_key
	FROM customers c CROSS JOIN office_staff m CROSS JOIN reservations r LIMIT 0`
