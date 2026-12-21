//go:build integration

package booking_test

import (
	"testing"

	"example.com/backend/tests/fixtures/pgtest"
)

func setupDatabase(t *testing.T) {
	t.Helper()
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
}
