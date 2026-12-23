package subscriber

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
)

var (
	ErrConfig = inbox.ErrConfig
	ErrAccess = inbox.ErrAccess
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
	return inbox.CheckAccess(ctx, pool, AccessSQL)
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
