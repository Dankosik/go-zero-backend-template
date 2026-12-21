//go:build integration

package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/pgtest"
)

type offlineExporter struct{ attempted bool }

func (e *offlineExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	e.attempted = true
	return errors.New("collector offline")
}

func (*offlineExporter) Shutdown(context.Context) error { return nil }

func TestRecordRetainedPublication(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile("publish_event_v1.json")
	check(err)
	var want outbox.PublishEventV1
	check(json.Unmarshal(raw, &want))
	msg, err := want.Message()
	check(err)
	c := pgtest.Start(t)
	c.Provision(t, "../../../examples/messaging/orders", "orders", "app,worker")
	ctx := t.Context()
	app, err := pgx.Connect(ctx, c.DSN("orders_app"))
	check(err)
	defer app.Close(ctx)
	reader, err := pgx.Connect(ctx, c.DSN("orders_worker"))
	check(err)
	defer reader.Close(ctx)
	client, err := enqueue.NewInserter()
	check(err)
	exporter := new(offlineExporter)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	defer func() { check(provider.Shutdown(ctx)) }()
	tx, err := app.Begin(ctx)
	check(err)
	defer func() { _ = tx.Rollback(ctx) }()
	request, span := provider.Tracer("orders").Start(ctx, "draft")
	bad := msg.Header["ce-id"]
	msg.Header["ce-id"] = []string{want.EventID, want.EventID}
	if _, err := outbox.Record(request, tx, client, want.Destination, msg); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("duplicate event ID returned %v", err)
	}
	msg.Header["ce-id"] = bad
	record, err := outbox.Record(request, tx, client, want.Destination, msg)
	check(err)
	span.End()
	msg.Data[0]++
	msg.Header["ce-id"][0] = ""
	var count int
	check(reader.QueryRow(ctx, "SELECT count(*) FROM app.river_job").Scan(&count))
	if !exporter.attempted || count != 0 {
		t.Fatal("expected a failed export and no visible publication before commit")
	}
	check(tx.Commit(ctx))
	var got outbox.PublishEventV1
	var jobID int64
	check(reader.QueryRow(ctx, `SELECT count(*) OVER (), id, args FROM app.river_job
		WHERE kind='publish_event_v1' AND queue='publish' AND state='available'`).Scan(&count, &jobID, &got))
	if count != 1 || !reflect.DeepEqual(got, want) ||
		record.EventID != want.EventID || record.JobID != jobID || record.Binding != want.Binding() {
		t.Fatal("recorded publication or decision differs from the retained v1 obligation")
	}
}
