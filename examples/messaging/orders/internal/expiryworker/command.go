package expiryworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

func Main(register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) {
	jobs.Main("orders", "examples/messaging/orders/etc/orders-jobs.yaml", func(ctx context.Context, pool *pgxpool.Pool) error {
		worker := &Worker{Pool: pool}
		startup, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := worker.CheckPermissions(startup); err != nil {
			return jobs.ErrAccess
		}
		return jobs.Run(ctx, pool, register(worker))
	})
}
