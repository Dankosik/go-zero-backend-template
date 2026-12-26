package producer

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (svc.EnqueueTx, error) {
	return mailjob.Attach(extra, pool, deliverySpec)
}

func deliverySpec(reservationID string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey:     "booking_confirmation:" + reservationID,
		SourceKind:      "booking_confirmation",
		SourceID:        reservationID,
		TemplateName:    "booking_confirmation",
		TemplateVersion: 1,
		SendBy:          now.Add(time.Hour),
	}
}
