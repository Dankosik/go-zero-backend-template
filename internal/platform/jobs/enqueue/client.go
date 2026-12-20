package enqueue

import (
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const MaxAttempts = 10

func NewInserter() (*river.Client[pgx.Tx], error) {
	return river.NewClient(riverpgxv5.New(nil), &river.Config{
		Schema:      "app",
		MaxAttempts: MaxAttempts,
		Logger:      slog.New(slog.DiscardHandler),
	})
}
