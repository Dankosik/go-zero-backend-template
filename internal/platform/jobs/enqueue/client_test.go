package enqueue

import (
	"context"
	"encoding/json"
	"testing"

	"example.com/backend/internal/platform/runtime"
	"github.com/riverqueue/river/rivertype"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestTraceMetadataInjectsAndPreservesExistingFields(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ctx, span := tp.Tracer("test").Start(local.WithOperationRef(t.Context(), "0123456789abcdef"), "enqueue")
	defer span.End()
	wantTP := local.Traceparent(ctx)

	existing := &rivertype.JobInsertParams{Metadata: []byte(`{"traceparent":"keep","custom":1}`)}
	empty := &rivertype.JobInsertParams{}
	mw := &traceMetadata{}
	called := false
	_, err := mw.InsertMany(ctx, []*rivertype.JobInsertParams{existing, empty}, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		called = true
		return nil, nil
	})
	if err != nil || !called {
		t.Fatalf("InsertMany failed: %v (called=%v)", err, called)
	}
	var gotEmpty map[string]any
	if err := json.Unmarshal(empty.Metadata, &gotEmpty); err != nil {
		t.Fatal(err)
	}
	if gotEmpty["traceparent"] != wantTP || gotEmpty["op_ref"] != "0123456789abcdef" {
		t.Fatalf("empty metadata = %v, want traceparent %q and op_ref", gotEmpty, wantTP)
	}
	var gotExisting map[string]any
	if err := json.Unmarshal(existing.Metadata, &gotExisting); err != nil {
		t.Fatal(err)
	}
	if gotExisting["traceparent"] != "keep" || gotExisting["op_ref"] != "0123456789abcdef" || gotExisting["custom"] != float64(1) {
		t.Fatalf("existing metadata overwritten: %v", gotExisting)
	}
}
