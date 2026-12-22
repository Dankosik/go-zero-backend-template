package stock_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"

	"github.com/google/uuid"
)

func allowAll(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
	return nil
}

func TestValidReasonRejectsTimeoutAndWrongOutcome(t *testing.T) {
	for _, tc := range []struct {
		outcome stock.Outcome
		reason  stock.Reason
		want    bool
	}{
		{stock.OutcomeConfirmed, stock.ReasonPaymentSettled, true},
		{stock.OutcomeConfirmed, stock.ReasonPaymentDeclined, false},
		{stock.OutcomeConfirmed, stock.Reason("timeout"), false},
		{stock.OutcomeReleased, stock.ReasonPaymentDeclined, true},
		{stock.OutcomeReleased, stock.ReasonPaymentCancelled, true},
		{stock.OutcomeReleased, stock.ReasonPaymentReversed, true},
		{stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, true},
		{stock.OutcomeReleased, stock.ReasonOperatorRemedy, true},
		{stock.OutcomeReleased, stock.ReasonPaymentSettled, false},
		{stock.OutcomeReleased, stock.Reason("timeout"), false},
		{stock.OutcomeReleased, stock.Reason("expired"), false},
		{stock.OutcomeReleased, stock.Reason(""), false},
		{stock.Outcome("other"), stock.ReasonPaymentDeclined, false},
	} {
		if got := stock.ValidReason(tc.outcome, tc.reason); got != tc.want {
			t.Fatalf("ValidReason(%q, %q) = %v, want %v", tc.outcome, tc.reason, got, tc.want)
		}
	}
}

func TestStoreFailsClosedOnZeroValueAndInvalidInputs(t *testing.T) {
	ctx := t.Context()
	actor := stock.Actor{TenantID: uuid.Must(uuid.NewV7()), PrincipalID: uuid.Must(uuid.NewV7())}
	validReserve := stock.ReserveRequest{
		OrderID:  uuid.Must(uuid.NewV7()),
		SKU:      "SKU-1",
		Quantity: 1,
		Key:      uuid.Must(uuid.NewV7()),
	}
	validRelease := stock.DecisionRequest{
		ReservationID: uuid.Must(uuid.NewV7()),
		OrderID:       validReserve.OrderID,
		Key:           uuid.Must(uuid.NewV7()),
		Reason:        stock.ReasonPaymentDeclined,
		EvidenceRef:   "pay-1",
	}

	var zero stock.Store
	if _, _, err := zero.Reserve(ctx, actor, validReserve); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Reserve = %v, want ErrForbidden", err)
	}
	if _, err := zero.Confirm(ctx, actor, validRelease); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Confirm = %v, want ErrForbidden", err)
	}
	if _, err := zero.Release(ctx, actor, validRelease); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Release = %v, want ErrForbidden", err)
	}
	if _, err := zero.Get(ctx, actor, validRelease.ReservationID); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Get = %v, want ErrForbidden", err)
	}
	if err := zero.CheckStartup(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("zero Store.CheckStartup = %v, want ErrTarget", err)
	}
	if zero.Ready(ctx) {
		t.Fatal("zero Store.Ready = true, want false")
	}

	s := stock.Store{Authorize: allowAll}
	for _, badActor := range []stock.Actor{
		{},
		{TenantID: actor.TenantID},
		{PrincipalID: actor.PrincipalID},
	} {
		if _, _, err := s.Reserve(ctx, badActor, validReserve); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Reserve(%+v) = %v, want ErrForbidden", badActor, err)
		}
		if _, err := s.Release(ctx, badActor, validRelease); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Release(%+v) = %v, want ErrForbidden", badActor, err)
		}
		if _, err := s.Get(ctx, badActor, validRelease.ReservationID); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Get(%+v) = %v, want ErrForbidden", badActor, err)
		}
	}

	for _, bad := range []stock.ReserveRequest{
		{SKU: "SKU-1", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU\x001", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: string([]byte{0xff}), Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: strings.Repeat("a", 129), Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: 0, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: -3, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: 1},
	} {
		if _, _, err := s.Reserve(ctx, actor, bad); !errors.Is(err, stock.ErrInvalidInput) {
			t.Fatalf("Reserve(%+v) = %v, want ErrInvalidInput", bad, err)
		}
	}

	for _, bad := range []stock.DecisionRequest{
		{OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.Reason("timeout"), EvidenceRef: "timer-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: ""},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay\x001"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: string([]byte{0xff})},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: strings.Repeat("e", 257)},
	} {
		if _, err := s.Release(ctx, actor, bad); !errors.Is(err, stock.ErrInvalidInput) {
			t.Fatalf("Release(%+v) = %v, want ErrInvalidInput", bad, err)
		}
	}

	if _, _, err := stock.ReserveTx(ctx, nil, actor, validReserve, allowAll); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("ReserveTx with nil tx = %v, want ErrTarget", err)
	}
	if _, _, err := stock.ConfirmTx(ctx, nil, actor, stock.DecisionRequest{
		ReservationID: validRelease.ReservationID,
		OrderID:       validRelease.OrderID,
		Key:           validRelease.Key,
		Reason:        stock.ReasonPaymentSettled,
		EvidenceRef:   "pay-1",
	}, allowAll); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("ConfirmTx with nil tx = %v, want ErrTarget", err)
	}
	if _, _, err := stock.ReleaseTx(ctx, nil, actor, validRelease, allowAll); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("ReleaseTx with nil tx = %v, want ErrTarget", err)
	}

	if _, _, err := s.Reserve(ctx, actor, validReserve); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Reserve with nil DB = %v, want ErrTarget", err)
	}
	if _, err := s.Release(ctx, actor, validRelease); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Release with nil DB = %v, want ErrTarget", err)
	}
	if _, err := s.Get(ctx, actor, uuid.Nil); !errors.Is(err, stock.ErrInvalidInput) {
		t.Fatalf("Get with nil ID = %v, want ErrInvalidInput", err)
	}
	if _, err := s.Get(ctx, actor, validRelease.ReservationID); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Get with nil DB = %v, want ErrTarget", err)
	}
}
