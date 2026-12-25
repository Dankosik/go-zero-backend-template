//go:build integration

package booking_test

import (
	"context"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/pgtest"
)

func setupDatabase(t *testing.T) string {
	t.Helper()
	return pgtest.Start(t).AdminDSN("postgres")
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}
