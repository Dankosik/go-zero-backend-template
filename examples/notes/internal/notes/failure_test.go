package notes

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/postgres"
)

func TestStatementTimeoutAndLostCommit(t *testing.T) {
	server := &pgconn.PgError{Code: "57014"}
	err := commandFailure(t.Context(), server)
	if kind, cause := postgres.Classify(t.Context(), err); !errors.Is(err, ErrTimeout) || kind != postgres.Timeout || cause != "57014" {
		t.Fatalf("statement timeout lost PostgreSQL cause, got %v/%s", kind, cause)
	}
	interrupted, cancel := context.WithCancel(t.Context())
	cancel()
	if err := commandFailure(interrupted, server); !errors.Is(err, context.Canceled) {
		t.Fatal("statement failure hid caller cancellation")
	}
	if err := commitFailure(errors.Join(postgres.ErrCommitUnknown, server)); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal("timeout after commit dispatch allowed an unsafe retry")
	}
}
