package enqueue

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"testing"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

func BenchmarkTraceMetadata(b *testing.B) {
	parent := correlation.ParseTraceparent("00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01")
	ctx := trace.ContextWithSpanContext(correlation.WithOperationRef(b.Context(), "0123456789abcdef"), parent)
	insert := func(context.Context) ([]*rivertype.JobInsertResult, error) { return nil, nil }
	for _, size := range []int{1, 32} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			batch := make([]*rivertype.JobInsertParams, size)
			for i := range batch {
				batch[i] = new(rivertype.JobInsertParams)
			}
			empty := []byte("{}")
			for b.Loop() {
				for _, job := range batch {
					job.Metadata = empty
				}
				if _, err := injectTraceMetadata(ctx, batch, insert); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestTraceMetadataOmitsMissingFields(t *testing.T) {
	const parent = "00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01"
	for _, tc := range []struct {
		ctx  context.Context
		want string
	}{
		{t.Context(), "{}"},
		{correlation.WithOperationRef(t.Context(), "0123456789abcdef"), `{"op_ref":"0123456789abcdef"}`},
		{trace.ContextWithSpanContext(t.Context(), correlation.ParseTraceparent(parent)), `{"traceparent":"` + parent + `"}`},
	} {
		job := &rivertype.JobInsertParams{Metadata: []byte("{}")}
		_, err := injectTraceMetadata(tc.ctx, []*rivertype.JobInsertParams{job}, func(context.Context) ([]*rivertype.JobInsertResult, error) {
			return nil, nil
		})
		if err != nil || string(job.Metadata) != tc.want {
			t.Errorf("metadata = %s, error = %v, want %s", job.Metadata, err, tc.want)
		}
	}
}

func TestTraceMetadataInjectsAndPreservesExistingFields(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ctx, span := tp.Tracer("test").Start(correlation.WithOperationRef(t.Context(), "0123456789abcdef"), "enqueue")
	defer span.End()
	wantTP := correlation.Traceparent(ctx)

	existing := &rivertype.JobInsertParams{Metadata: []byte(`{"traceparent":"keep","custom":1,"sequence":9007199254740993,"nested":{"count":9007199254740993,"u64":18446744073709551615,"tag":"preserve"}}`)}
	empty := &rivertype.JobInsertParams{}
	riverDefault := &rivertype.JobInsertParams{Metadata: []byte(`{}`)}
	mw := river.JobInsertMiddlewareFunc(injectTraceMetadata)
	called := false
	_, err := mw.InsertMany(ctx, []*rivertype.JobInsertParams{empty, existing, riverDefault}, func(context.Context) ([]*rivertype.JobInsertResult, error) {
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
	empty.Metadata[0] = ' '
	if !bytes.Equal(riverDefault.Metadata, wantDeterministic) {
		t.Fatalf("another job's metadata changed: %s", riverDefault.Metadata)
	}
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
