package enqueue

import (
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const MaxAttempts = 10

const InsertAccess = `has_sequence_privilege('app.river_job_id_seq', 'USAGE')
	AND has_function_privilege('app.river_job_state_in_bitmask(bit,app.river_job_state)', 'EXECUTE')
	AND has_table_privilege('app.river_job', 'SELECT')
	AND has_column_privilege('app.river_job', 'kind', 'UPDATE')
	AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'INSERT'))
		FROM unnest(ARRAY['id','args','created_at','kind','max_attempts','metadata','priority',
			'queue','scheduled_at','state','tags','unique_key','unique_states']) AS col)`

func NewInserter() (*river.Client[pgx.Tx], error) {
	return river.NewClient(riverpgxv5.New(nil), &river.Config{
		Schema:      "app",
		MaxAttempts: MaxAttempts,
		Logger:      slog.New(slog.DiscardHandler),
	})
}
