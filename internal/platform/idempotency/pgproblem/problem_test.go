package pgproblem_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/postgres"
)

func TestCanceledCaller(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	if pgproblem.Handle(ctx, w, nil) {
		t.Fatal("cancellation consumed a successful result")
	}
	if !pgproblem.Handle(ctx, w, context.Canceled) || w.Body.Len() != 0 {
		t.Fatal("canceled caller should stop the handler without another write")
	}
	for _, cause := range []error{postgres.ErrCommitUnknown, idempotency.ErrUnresolved} {
		w := httptest.NewRecorder()
		if !pgproblem.Handle(ctx, w, errors.Join(cause, context.Canceled)) {
			t.Fatalf("caller cancellation hid %v", cause)
		}
		var problem struct {
			Code string `json:"code"`
		}
		if w.Code != http.StatusInternalServerError || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Code != "outcome_unknown" {
			t.Fatalf("uncertain write after cancellation: HTTP %d %s", w.Code, w.Body)
		}
	}
}
