package subscriber

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const (
	LogicalConsumer = "mail.invitation_created"
	DefaultDurable  = "MAIL_INVITATION_CREATED"

	SendWindow      = 24 * time.Hour
	SourceKind      = "invitation"
	TemplateName    = "invitation"
	TemplateVersion = int64(1)

	AccessSQL = "SELECT " + mailenqueue.AccessSQL +
		" AND has_table_privilege('app.mail_deliveries', 'SELECT')"

	ReconcileAccessSQL = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('app.inbox', 'SELECT')
		AND has_table_privilege('app.inbox_quarantine', 'SELECT,INSERT')
		AND has_column_privilege('app.inbox_quarantine', 'last_seen_at', 'UPDATE')
		AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')
		AND has_table_privilege('app.inbox_subscription', 'SELECT,INSERT')
		AND has_column_privilege('app.inbox_subscription', 'through_sequence', 'UPDATE')
		AND has_column_privilege('app.inbox_subscription', 'pending_sequences', 'UPDATE')
		AND has_column_privilege('app.inbox_subscription', 'earliest_deadline', 'UPDATE')
		AND has_column_privilege('app.inbox_subscription', 'completed_at', 'UPDATE')
		AND has_column_privilege('app.inbox_subscription', 'duration_ms', 'UPDATE')
		AND has_column_privilege('app.inbox_subscription', 'pass_count', 'UPDATE')
		AND has_table_privilege('app.inbox_reconcile_gaps', 'SELECT')
		AND has_column_privilege('app.inbox_reconcile_gaps', 'logical_consumer', 'INSERT')
		AND has_column_privilege('app.inbox_reconcile_gaps', 'stream_generation', 'INSERT')
		AND has_column_privilege('app.inbox_reconcile_gaps', 'from_sequence', 'INSERT')
		AND has_column_privilege('app.inbox_reconcile_gaps', 'to_sequence', 'INSERT')
		AND has_column_privilege('app.inbox_reconcile_gaps', 'reason', 'INSERT')`
)

var (
	ErrConfig = errors.New("mail_subscriber_config_invalid")
	ErrAccess = errors.New("mail_subscriber_access_failed")
)

func NewApply() (inbox.Apply, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return inbox.Handle(contract.DecodeCreated, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, _ event.Identity, inv contract.InvitationCreated) error {
		return recordMail(ctx, tx, inserter, inv)
	}), nil
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, AccessSQL).Scan(&ok)
	if err != nil || !ok {
		return ErrAccess
	}
	return nil
}

func CheckReconcileAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, ReconcileAccessSQL).Scan(&ok)
	if err != nil || !ok {
		return ErrAccess
	}
	return nil
}

func Run(ctx context.Context, pool *pgxpool.Pool, sub js.Consumer, logicalConsumer, generation string) error {
	if strings.TrimSpace(logicalConsumer) == "" || strings.TrimSpace(generation) == "" || sub == nil {
		return ErrConfig
	}
	if pool == nil {
		return ErrAccess
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	runner, err := inbox.NewSubscriber(startup, pool)
	if err == nil {
		err = CheckAccess(startup, pool)
	}
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // clean exit when parent context cancels startup
		}
		return ErrAccess
	}
	apply, err := NewApply()
	if err != nil {
		return err
	}
	return runner.Run(ctx, sub, logicalConsumer, generation, apply)
}

func Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	id, inv, err := contract.DecodeCreated(d.Message)
	if err != nil {
		return false, err
	}
	found, err := inbox.Match(ctx, tx, d.LogicalConsumer, id)
	if err != nil {
		return false, err
	}
	var (
		gotKind      string
		gotSourceID  string
		gotTemplate  string
		gotVersion   int64
		jobAccounted bool
	)
	err = tx.QueryRow(ctx, `SELECT d.source_kind, d.source_id::text, d.template_name, d.template_version,
			d.status <> 'pending' OR (
				SELECT count(*) > 0 FROM app.river_job j
				WHERE j.kind = $2 AND j.queue = $3
				  AND j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			)
		FROM app.mail_deliveries d
		WHERE d.delivery_key = $1`, deliveryKey(inv.InvitationID), mailenqueue.Kind, mailenqueue.Queue).
		Scan(&gotKind, &gotSourceID, &gotTemplate, &gotVersion, &jobAccounted)
	if errors.Is(err, pgx.ErrNoRows) {
		if found {
			return false, inbox.ErrConflict
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if gotKind != SourceKind || gotSourceID != inv.InvitationID || gotTemplate != TemplateName || gotVersion != TemplateVersion {
		return false, inbox.ErrConflict
	}
	if !found {
		found, err = inbox.Match(ctx, tx, d.LogicalConsumer, id)
		if err != nil || !found {
			return false, err
		}
	}
	if !jobAccounted {
		return false, inbox.ErrUncertain
	}
	return true, nil
}

func deliveryKey(invitationID string) string {
	return "invitation:" + invitationID
}

func recordMail(ctx context.Context, tx pgx.Tx, inserter *river.Client[pgx.Tx], inv contract.InvitationCreated) error {
	spec := mailenqueue.Spec{
		DeliveryKey:     deliveryKey(inv.InvitationID),
		SourceKind:      SourceKind,
		SourceID:        inv.InvitationID,
		TemplateName:    TemplateName,
		TemplateVersion: TemplateVersion,
		SendBy:          inv.OccurredAt.Add(SendWindow),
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
