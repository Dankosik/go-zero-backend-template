package svc

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ServiceContext struct {
	Pool     *pgxpool.Pool
	Customer func(context.Context) (uuid.UUID, error)
}
