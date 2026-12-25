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
	allow := func() bool { return true }

	if err := (repository.Store{}).CheckReplay(t.Context()); !errors.Is(err, repository.ErrUnavailable) {
		t.Fatalf("CheckReplay(nil pool) = %v, want ErrUnavailable", err)
	}

	for _, tc := range []struct {
		name   string
		store  repository.Store
		permit func() bool
	}{
		{"nil_pool", repository.Store{Inserter: inserter}, allow},
		{"nil_inserter", repository.Store{Pool: nonNilPool}, allow},
		{"nil_permit", repository.Store{Pool: nonNilPool, Inserter: inserter}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.store.Save(t.Context(), repository.Request{}, tc.permit); !errors.Is(err, repository.ErrUnavailable) {
				t.Fatalf("Save(%s) = %v, want ErrUnavailable", tc.name, err)
			}
		})
	}
}
