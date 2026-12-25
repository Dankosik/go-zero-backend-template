package enqueue

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/runtime/correlation"
)

const MaxAttempts = 10

const InsertAccess = `has_sequence_privilege('app.river_job_id_seq', 'USAGE')
	AND has_function_privilege('app.river_job_state_in_bitmask(bit,app.river_job_state)', 'EXECUTE')
	AND has_table_privilege('app.river_job', 'SELECT')
	AND has_column_privilege('app.river_job', 'kind', 'UPDATE')
	AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'INSERT'))
		FROM unnest(ARRAY['id','args','created_at','kind','max_attempts','metadata','priority',
			'queue','scheduled_at','state','tags','unique_key','unique_states']) AS col)`

func TracePlugin() rivertype.Plugin {
	return river.JobInsertMiddlewareFunc(injectTraceMetadata)
}

func NewInserter() (*river.Client[pgx.Tx], error) {
	return river.NewClient(riverpgxv5.New(nil), &river.Config{
		Schema:      "app",
		MaxAttempts: MaxAttempts,
		Logger:      slog.New(slog.DiscardHandler),
		Plugins:     []rivertype.Plugin{TracePlugin()},
	})
}

func injectTraceMetadata(ctx context.Context, manyParams []*rivertype.JobInsertParams, doInner func(context.Context) ([]*rivertype.JobInsertResult, error)) ([]*rivertype.JobInsertResult, error) {
	tp := correlation.Traceparent(ctx)
	opRef := correlation.OperationRef(ctx)
	if tp != "" || opRef != "" {
		for _, params := range manyParams {
			params.Metadata = mergeMetadata(params.Metadata, tp, opRef)
		}
	}
	return doInner(ctx)
}

func mergeMetadata(raw []byte, traceparent, opRef string) []byte {
	var data map[string]jsontext.Value
	if len(raw) == 0 {
		data = make(map[string]jsontext.Value, 2)
	} else if err := json.Unmarshal(raw, &data); err != nil || data == nil {
		return raw
	}
	changed := false
	if traceparent != "" {
		if _, exists := data["traceparent"]; !exists {
			value, err := json.Marshal(traceparent)
			if err != nil {
				return raw
			}
			data["traceparent"] = value
			changed = true
		}
	}
	if opRef != "" {
		if _, exists := data["op_ref"]; !exists {
			value, err := json.Marshal(opRef)
			if err != nil {
				return raw
			}
			data["op_ref"] = value
			changed = true
		}
	}
	if !changed {
		return raw
	}
	encoded, err := json.Marshal(data, json.Deterministic(true))
	if err != nil {
		return raw
	}
	return encoded
}
