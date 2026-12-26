// Package mailenqueue records transactional mail delivery intents and enqueues River jobs atomically.
package mailenqueue

import (
	"context"
	"errors"
	"regexp"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	// Kind is the River job kind processed by mailworker.Worker.
	Kind = "mail_send_v1"
	// Queue is the River queue dedicated to outbound mail delivery.
	Queue = "mail"

	// AccessSQL verifies least-privilege insert permissions for transactional mail enqueuers.
	AccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'INSERT'))
		FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
			'template_name','template_version','send_by']) AS col)`
)

var (
	// ErrInvalid indicates an invalid delivery specification or missing transaction handles.
	ErrInvalid   = errors.New("mail_spec_invalid")
	templateName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
)

// Args identifies a recorded mail delivery row for River execution.
type Args struct {
	DeliveryID string `json:"delivery_id"`
	// RetryAt carries a provider delay from Work to River's NextRetry for this attempt only.
	RetryAt time.Time `json:"-"`
}

// Kind implements river.JobArgs.
func (Args) Kind() string { return Kind }

// InsertOpts pins mail jobs to the dedicated mail queue.
func (Args) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

// Spec describes a business intent to send one transactional email.
type Spec struct {
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

// Validate checks Spec invariants before database insertion.
func (s Spec) Validate() error {
	if s.DeliveryKey == "" || len(s.DeliveryKey) > 256 || !strict.CleanText(s.DeliveryKey) {
		return ErrInvalid
	}
	if s.SourceKind == "" || len(s.SourceKind) > 64 || !strict.CleanText(s.SourceKind) {
		return ErrInvalid
	}
	if !strict.ValidUUID(s.SourceID) {
		return ErrInvalid
	}
	if !templateName.MatchString(s.TemplateName) || s.TemplateVersion < 1 || s.SendBy.IsZero() {
		return ErrInvalid
	}
	return nil
}

// RecordTx inserts a unique delivery intent and its River job within tx.
// When delivery_key already exists, it returns (false, nil) without enqueuing a duplicate job.
// On error, roll back tx or return the error to the transaction owner. The delivery
// row may already have been inserted when enqueuing fails.
func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (created bool, err error) {
	if tx == nil || client == nil {
		return false, ErrInvalid
	}
	if err := spec.Validate(); err != nil {
		return false, err
	}
	deliveryID := uuid.NewV7().String()
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`,
		deliveryID, spec.DeliveryKey, spec.SourceKind, spec.SourceID,
		spec.TemplateName, spec.TemplateVersion, spec.SendBy.UTC())
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := client.InsertTx(ctx, tx, Args{DeliveryID: deliveryID}, nil); err != nil {
		return false, err
	}
	return true, nil
}
