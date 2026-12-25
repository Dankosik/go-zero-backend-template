package local

import (
	"io"
	"log/slog"

	"example.com/backend/internal/platform/runtime/correlation"
)

func NewHandler(w io.Writer) slog.Handler {
	return correlation.NewHandler(w)
}

func NewLogger(w io.Writer) *slog.Logger {
	return correlation.NewLogger(w)
}
