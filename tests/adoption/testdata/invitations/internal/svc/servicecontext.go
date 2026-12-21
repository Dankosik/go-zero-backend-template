package svc

import "github.com/jackc/pgx/v5/pgxpool"

type ServiceContext struct {
	Pool     *pgxpool.Pool
	MaxBytes int64
}
