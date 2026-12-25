package enqueue

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"testing"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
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
	wantTP := correlation.Traceparent(ctx)

	existing := &rivertype.JobInsertParams{Metadata: []byte(`{"traceparent":"keep","custom":1,"sequence":9007199254740993,"nested":{"count":9007199254740993,"u64":18446744073709551615,"tag":"preserve"}}`)}
	empty := &rivertype.JobInsertParams{}
	mw := river.JobInsertMiddlewareFunc(injectTraceMetadata)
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
	wantDeterministic := []byte(`{"op_ref":"0123456789abcdef","traceparent":"` + wantTP + `"}`)
	for range 16 {
		p := &rivertype.JobInsertParams{}
		if _, err := mw.InsertMany(ctx, []*rivertype.JobInsertParams{p}, func(context.Context) ([]*rivertype.JobInsertResult, error) {
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(p.Metadata, wantDeterministic) {
			t.Fatalf("metadata = %s, want deterministic %s", p.Metadata, wantDeterministic)
		}
	}
	var gotExisting map[string]jsontext.Value
	if err := json.Unmarshal(existing.Metadata, &gotExisting); err != nil {
		t.Fatal(err)
	}
	if string(gotExisting["traceparent"]) != `"keep"` ||
		string(gotExisting["op_ref"]) != `"0123456789abcdef"` ||
		string(gotExisting["custom"]) != `1` ||
		string(gotExisting["sequence"]) != `9007199254740993` {
		t.Fatalf("existing metadata mutated: %s", string(existing.Metadata))
	}
	var nested map[string]jsontext.Value
	if err := json.Unmarshal(gotExisting["nested"], &nested); err != nil {
		t.Fatal(err)
	}
	if string(nested["count"]) != `9007199254740993` ||
		string(nested["u64"]) != `18446744073709551615` ||
		string(nested["tag"]) != `"preserve"` {
		t.Fatalf("nested metadata mutated: %s", string(gotExisting["nested"]))
	}
	for _, untouched := range [][]byte{
		[]byte(`null`),
		[]byte(`[1,2,3]`),
		[]byte(`{invalid`),
		[]byte(`{"traceparent":"keep","op_ref":"fedcba9876543210","sequence":9007199254740993}`),
	} {
		params := &rivertype.JobInsertParams{Metadata: append([]byte(nil), untouched...)}
		if _, err := mw.InsertMany(ctx, []*rivertype.JobInsertParams{params}, func(context.Context) ([]*rivertype.JobInsertResult, error) {
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(params.Metadata, untouched) {
			t.Fatalf("metadata %s changed to %s", untouched, params.Metadata)
		}
	}
}
