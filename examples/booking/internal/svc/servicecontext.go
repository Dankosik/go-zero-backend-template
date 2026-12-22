package svc

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
		return err
	}
	if accessSQL != "" {
		var ok bool
		if err := pool.QueryRow(ctx, accessSQL).Scan(&ok); err != nil || !ok {
			return errors.New("booking delivery access check failed")
		}
	}
	return nil
}

type ServiceContext struct {
	Pool         *pgxpool.Pool
	MaxBytes     int64
	Customer     func(context.Context) (uuid.UUID, error)
	AfterReserve func(context.Context, pgx.Tx, string) error
}

func CustomerID(ctx context.Context, pool *pgxpool.Pool, issuer, subject string) (uuid.UUID, error) {
	var id uuid.UUID
	err := pool.QueryRow(ctx, "SELECT account_id FROM customers WHERE issuer = $1 AND subject = $2", issuer, subject).Scan(&id)
	return id, err
}

const ReservationProjection = `SELECT c.account_id, c.issuer, c.subject,
	m.customer_id, m.office, m.rooms, m.manages,
	r.reservation_id, r.customer_id, r.office, r.room, r.request_key
	FROM customers c CROSS JOIN office_staff m CROSS JOIN reservations r LIMIT 0`
