package mailjob_test

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/proc"
)

func TestAttachRequiresScopePoolAndSpec(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/mail")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	spec := func(id string, _ time.Time) mailenqueue.Spec {
		return mailenqueue.Spec{SourceID: id}
	}
	var sealed *proc.Scope
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		sealed = extra
		if enqueue, err := mailjob.Attach(extra, nil, spec); enqueue != nil || err == nil {
			t.Fatal("accepted missing pool")
		}
		if enqueue, err := mailjob.Attach[string](extra, pool, nil); enqueue != nil || err == nil {
			t.Fatal("accepted missing specification")
		}
		enqueue, err := mailjob.Attach(extra, pool, spec)
		if err != nil || enqueue == nil {
			t.Fatalf("attach: %v", err)
		}
		return nil
	})
	t.Cleanup(resources.Close)
	if err != nil {
		t.Fatal(err)
	}
	if resources.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable producer did not prevent readiness")
	}
	if enqueue, err := mailjob.Attach(sealed, pool, spec); enqueue != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatal("producer escaped without registration")
	}
}
