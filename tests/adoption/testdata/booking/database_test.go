//go:build auth && !messaging

package booking_test

import (
	"os"
	"testing"
)

func setupDatabase(t *testing.T) {
	t.Helper()
	if os.Getenv("P15_DATABASE_URL") == "" {
		t.Fatal("set P15_DATABASE_URL to a disposable PostgreSQL database")
	}
}
