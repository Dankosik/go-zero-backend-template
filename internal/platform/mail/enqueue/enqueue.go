package mailenqueue

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"example.com/backend/internal/platform/jobs/enqueue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	Kind  = "mail_send_v1"
	Queue = "mail"

	AccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'INSERT'))
		FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
			'template_name','template_version','send_by']) AS col)`
)

var (
	ErrInvalid   = errors.New("mail_spec_invalid")
	templateName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
)

type Args struct {
	DeliveryID string `json:"delivery_id"`
}

func (Args) Kind() string { return Kind }

type Spec struct {
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

func (s Spec) Validate() error {
	if s.DeliveryKey == "" || len(s.DeliveryKey) > 256 || !cleanText(s.DeliveryKey) {
		return ErrInvalid
	}
	if s.SourceKind == "" || len(s.SourceKind) > 64 || !cleanText(s.SourceKind) {
		return ErrInvalid
	}
	id, err := uuid.Parse(s.SourceID)
	if err != nil || id == uuid.Nil || id.String() != s.SourceID {
		return ErrInvalid
	}
	if !templateName.MatchString(s.TemplateName) || s.TemplateVersion < 1 || s.SendBy.IsZero() {
		return ErrInvalid
	}
	return nil
}

func cleanText(s string) bool {
	return utf8.ValidString(s) && strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsControl(r)
	}) < 0
}

func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (string, bool, error) {
	if tx == nil || client == nil {
		return "", false, ErrInvalid
	}
	if err := spec.Validate(); err != nil {
		return "", false, err
	}
	deliveryID, err := uuid.NewV7()
	if err != nil {
		return "", false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`,
		deliveryID, spec.DeliveryKey, spec.SourceKind, spec.SourceID,
		spec.TemplateName, spec.TemplateVersion, spec.SendBy.UTC())
	if err != nil {
		return "", false, err
	}
	if tag.RowsAffected() == 0 {
		return "", false, nil
	}
	opts := &river.InsertOpts{Queue: Queue}
	if parent := traceparent(ctx); parent != "" {
		opts.Metadata, _ = json.Marshal(map[string]string{"traceparent": parent})
	}
	if _, err := client.InsertTx(ctx, tx, Args{DeliveryID: deliveryID.String()}, opts); err != nil {
		return "", false, err
	}
	return deliveryID.String(), true, nil
}

func traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}
