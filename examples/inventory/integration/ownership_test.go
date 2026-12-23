//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func TestInventoryConnectionOwnership(t *testing.T) {
	w := newWarehouse(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	tenant := uuid.Must(uuid.NewV7())
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}

	cfg := w.cluster.Config("inventory_app")
	cfg.MaxConns = 1
	oneSlot, err := postgres.NewPool(ctx, "inventory", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer oneSlot.Close()
	store := stock.Store{DB: oneSlot, Authorize: allowAuthorizer}

	w.seed(t, tenant, "OWN-1", 1)
	orderID := uuid.Must(uuid.NewV7())
	resKey := uuid.Must(uuid.NewV7())

	beforeReserve := oneSlot.Stat().AcquireCount()
	res, out, err := store.Reserve(ctx, actor, stock.ReserveRequest{
		OrderID: orderID, SKU: "OWN-1", Quantity: 1, Key: resKey,
	})
	if err != nil || out != idempotency.OutcomeCreated || res.ID == uuid.Nil {
		t.Fatalf("Reserve failed: (%+v, %q, %v)", res, out, err)
	}
	if delta := oneSlot.Stat().AcquireCount() - beforeReserve; delta != 1 {
		t.Fatalf("fresh Reserve acquired %d times, want 1", delta)
	}

	beforeRelease := oneSlot.Stat().AcquireCount()
	dec, err := store.Release(ctx, actor, stock.DecisionRequest{
		ReservationID: res.ID,
		OrderID:       orderID,
		Key:           uuid.Must(uuid.NewV7()),
		Reason:        stock.ReasonPaymentDeclined,
		EvidenceRef:   "pay-own-1",
	})
	if err != nil || dec.Outcome != stock.OutcomeReleased || dec.Replayed {
		t.Fatalf("Release failed: (%+v, %v)", dec, err)
	}
	if delta := oneSlot.Stat().AcquireCount() - beforeRelease; delta != 1 {
		t.Fatalf("fresh Release acquired %d times, want 1", delta)
	}

	held, err := oneSlot.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, _, busyErr := store.Reserve(ctx, actor, stock.ReserveRequest{
		OrderID: uuid.Must(uuid.NewV7()), SKU: "OWN-1", Quantity: 1, Key: uuid.Must(uuid.NewV7()),
	})
	elapsed := time.Since(start)
	held.Release()
	if !errors.Is(busyErr, stock.ErrDependencyUnavailable) || elapsed >= 500*time.Millisecond {
		t.Fatalf("busy pool Reserve returned %v in %v, want ErrDependencyUnavailable under 500ms", busyErr, elapsed)
	}
	if oneSlot.Stat().AcquiredConns() != 0 {
		t.Fatalf("busy pool leaked %d connections", oneSlot.Stat().AcquiredConns())
	}
}
