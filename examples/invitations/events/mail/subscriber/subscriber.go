package subscriber

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const (
	LogicalConsumer = "mail.invitation_created"
	DefaultDurable  = "MAIL_INVITATION_CREATED"

	AccessSQL = "SELECT " + mailenqueue.AccessSQL +
		" AND has_table_privilege('app.mail_deliveries', 'SELECT')"
)

var (
	ErrConfig = inbox.ErrConfig
	ErrAccess = inbox.ErrAccess
)

type deliveryIdentity struct {
	sourceKind      string
	sourceID        string
	templateName    string
	templateVersion int64
}

func deliveryIdentityFromSpec(spec mailenqueue.Spec) deliveryIdentity {
	return deliveryIdentity{
		sourceKind:      spec.SourceKind,
		sourceID:        spec.SourceID,
		templateName:    spec.TemplateName,
		templateVersion: spec.TemplateVersion,
	}
}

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
	spec := intent.DeliverySpec(notice.Initial(inv.InvitationID), inv.OccurredAt)
	var (
		got          deliveryIdentity
		jobAccounted bool
	)
	err = tx.QueryRow(ctx, `SELECT d.source_kind, d.source_id::text, d.template_name, d.template_version,
			d.status <> 'pending' OR (
				SELECT count(*) > 0 FROM app.river_job j
				WHERE j.kind = $2 AND j.queue = $3
				  AND j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			)
		FROM app.mail_deliveries d
		WHERE d.delivery_key = $1`, spec.DeliveryKey, mailenqueue.Kind, mailenqueue.Queue).
		Scan(&got.sourceKind, &got.sourceID, &got.templateName, &got.templateVersion, &jobAccounted)
	if errors.Is(err, pgx.ErrNoRows) {
		if found {
			return false, inbox.ErrConflict
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if got != deliveryIdentityFromSpec(spec) {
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

func recordMail(ctx context.Context, tx pgx.Tx, inserter *river.Client[pgx.Tx], inv contract.InvitationCreated) error {
	spec := intent.DeliverySpec(notice.Initial(inv.InvitationID), inv.OccurredAt)
	created, err := mailenqueue.RecordTx(ctx, tx, inserter, spec)
	if err != nil {
		return err
	}
	if created {
		return nil
	}
	var got deliveryIdentity
	err = tx.QueryRow(ctx, `SELECT source_kind, source_id::text, template_name, template_version
		FROM app.mail_deliveries WHERE delivery_key = $1`, spec.DeliveryKey).
		Scan(&got.sourceKind, &got.sourceID, &got.templateName, &got.templateVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return inbox.ErrConflict
	}
	if err != nil {
		return err
	}
	if got != deliveryIdentityFromSpec(spec) {
		return inbox.ErrConflict
	}
	slog.InfoContext(ctx, "mail_delivery_duplicate")
	return nil
}
