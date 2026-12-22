package subscriber

import (
	"context"
	"errors"
	"time"

	"example.com/backend/examples/invitations/events/contract"
	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/protobuf/proto"
)

const (
	SendWindow      = 24 * time.Hour
	SourceKind      = "invitation"
	TemplateName    = "invitation"
	TemplateVersion = int64(1)

	AccessSQL = "SELECT " + mailenqueue.AccessSQL +
		" AND has_table_privilege('app.mail_deliveries', 'SELECT')"
)

var (
	ErrConfig = errors.New("mail_subscriber_config_invalid")
	ErrAccess = errors.New("mail_subscriber_access_failed")
)

type Config struct {
	Postgres        postgres.Config
	JetStream       jetstream.Config
	LogicalConsumer string
	Durable         string
	Generation      string
	Telemetry       *telemetry.Config
}

type parsedInvitation struct {
	id         string
	occurredAt time.Time
}

func NewApply() (inbox.Apply, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return inbox.Handle(decode, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, _ event.Identity, inv parsedInvitation) error {
		return recordMail(ctx, tx, inserter, inv)
	}), nil
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, AccessSQL).Scan(&ok)
	if err != nil || !ok {
		return ErrAccess
	}
	return nil
}

func Run(ctx context.Context, pool *pgxpool.Pool, sub js.Consumer, logicalConsumer, generation string) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	runner, err := inbox.NewSubscriber(startup, pool)
	if err == nil {
		err = CheckAccess(startup, pool)
	}
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return ErrAccess
	}
	apply, err := NewApply()
	if err != nil {
		return err
	}
	return runner.Run(ctx, sub, logicalConsumer, generation, apply)
}

func RunWithConfig(ctx context.Context, cfg Config) (err error) {
	if cfg.LogicalConsumer == "" || cfg.Durable == "" || cfg.Generation == "" {
		return ErrConfig
	}
	var telCfg telemetry.Config
	if cfg.Telemetry != nil {
		telCfg = *cfg.Telemetry
	}
	tel, err := telemetry.Start(ctx, "mail-subscriber", telCfg)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(500 * time.Millisecond) }()

	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "mail", cfg.Postgres)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()
	defer pool.Close()

	runner, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return ErrAccess
	}
	if err := CheckAccess(startup, pool); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer func() {
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		err = errors.Join(err, client.Drain(drain))
	}()
	sub, err := client.Bind(startup, contract.Stream, cfg.Durable, contract.Created.Subject, inbox.HandlerBudget)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	apply, err := NewApply()
	if err != nil {
		return err
	}
	return runner.Run(ctx, sub, cfg.LogicalConsumer, cfg.Generation, apply)
}

func Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	id, inv, err := decode(d.Message)
	if err != nil {
		return false, err
	}
	found, err := inbox.Match(ctx, tx, d.LogicalConsumer, id)
	if err != nil || !found {
		return false, err
	}
	var (
		deliveryID  string
		gotKind     string
		gotSourceID string
		gotTemplate string
		gotVersion  int64
		status      string
	)
	err = tx.QueryRow(ctx, `SELECT delivery_id::text, source_kind, source_id::text,
			template_name, template_version, status
		FROM app.mail_deliveries WHERE delivery_key = $1`, deliveryKey(inv.id)).
		Scan(&deliveryID, &gotKind, &gotSourceID, &gotTemplate, &gotVersion, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, inbox.ErrConflict
	}
	if err != nil {
		return false, err
	}
	if gotKind != SourceKind || gotSourceID != inv.id || gotTemplate != TemplateName || gotVersion != TemplateVersion {
		return false, inbox.ErrConflict
	}
	if status == "pending" {
		var hasJob bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.river_job
			WHERE kind = $1 AND queue = $2 AND args->>'delivery_id' = $3
		)`, mailenqueue.Kind, mailenqueue.Queue, deliveryID).Scan(&hasJob)
		if err != nil {
			return false, err
		}
		if !hasJob {
			return false, inbox.ErrUncertain
		}
	}
	return true, nil
}

func deliveryKey(invitationID string) string {
	return "invitation:" + invitationID
}

func decode(msg event.Message) (event.Identity, parsedInvitation, error) {
	id, err := contract.Created.Parse(msg)
	if err != nil {
		return event.Identity{}, parsedInvitation{}, err
	}
	var data v1.InvitationCreated
	invUUID, err := uuid.Parse(id.Entity)
	if err != nil || invUUID == uuid.Nil || invUUID.String() != id.Entity || id.Revision != 1 ||
		proto.Unmarshal(msg.Data, &data) != nil || data.InvitationId != id.Entity {
		return event.Identity{}, parsedInvitation{}, event.ErrInvalid
	}
	occurredAt, err := id.OccurredAt()
	if err != nil {
		return event.Identity{}, parsedInvitation{}, event.ErrInvalid
	}
	return id, parsedInvitation{id: data.InvitationId, occurredAt: occurredAt}, nil
}

func recordMail(ctx context.Context, tx pgx.Tx, inserter *river.Client[pgx.Tx], inv parsedInvitation) error {
	spec := mailenqueue.Spec{
		DeliveryKey:     deliveryKey(inv.id),
		SourceKind:      SourceKind,
		SourceID:        inv.id,
		TemplateName:    TemplateName,
		TemplateVersion: TemplateVersion,
		SendBy:          inv.occurredAt.Add(SendWindow),
	}
	_, created, err := mailenqueue.RecordTx(ctx, tx, inserter, spec)
	if err != nil {
		return err
	}
	if created {
		return nil
	}
	var (
		gotKind     string
		gotSourceID string
		gotTemplate string
		gotVersion  int64
	)
	err = tx.QueryRow(ctx, `SELECT source_kind, source_id::text, template_name, template_version
		FROM app.mail_deliveries WHERE delivery_key = $1`, spec.DeliveryKey).
		Scan(&gotKind, &gotSourceID, &gotTemplate, &gotVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return inbox.ErrConflict
	}
	if err != nil {
		return err
	}
	if gotKind != spec.SourceKind || gotSourceID != spec.SourceID ||
		gotTemplate != spec.TemplateName || gotVersion != spec.TemplateVersion {
		return inbox.ErrConflict
	}
	logx.WithContext(ctx).Info("mail_delivery_duplicate")
	return nil
}
