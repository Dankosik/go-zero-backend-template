package repository_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/jobs/enqueue"
)

func TestStoreSaveAndCheckReplayNilGuards(t *testing.T) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	nonNilPool := &pgxpool.Pool{}

	if err := (repository.Store{}).CheckReplay(t.Context()); !errors.Is(err, repository.ErrUnavailable) {
		t.Fatalf("CheckReplay(nil pool) = %v, want ErrUnavailable", err)
	}

	for _, tc := range []struct {
		name  string
		store repository.Store
	}{
		{"nil_pool", repository.Store{Inserter: inserter}},
		{"nil_inserter", repository.Store{Pool: nonNilPool}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.store.Save(t.Context(), repository.Request{}); !errors.Is(err, repository.ErrUnavailable) {
				t.Fatalf("Save(%s) = %v, want ErrUnavailable", tc.name, err)
			}
		})
	}
}
