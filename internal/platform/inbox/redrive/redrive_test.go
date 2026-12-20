package redrive_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/inbox/redrive"
)

func TestApprovalRequired(t *testing.T) {
	for name, modify := range map[string]func(*redrive.Approval){
		"missing":   func(a *redrive.Approval) { *a = redrive.Approval{} },
		"identity":  func(a *redrive.Approval) { a.ID = "00000000-0000-0000-0000-000000000000" },
		"actor":     func(a *redrive.Approval) { a.Actor = " " },
		"consumer":  func(a *redrive.Approval) { a.Consumer = "" },
		"case":      func(a *redrive.Approval) { a.CaseID = "*" },
		"reason":    func(a *redrive.Approval) { a.Reason = "" },
		"action":    func(a *redrive.Approval) { a.Action = "reopen" },
		"discard":   func(a *redrive.Approval) { a.Action, a.Budget = "discard", 0 },
		"reconcile": func(a *redrive.Approval) { a.Action, a.Budget = "reconcile", 0 },
		"budget":    func(a *redrive.Approval) { a.Budget = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			approval := redrive.Approval{
				ID: "096e00ef-3021-4375-b7c1-bc218f39d078", Actor: "operator",
				Consumer: "ledger", CaseID: "086d5004-090e-4511-9c2a-a9030e6dd220",
				Action: "redrive", Reason: "restored", Budget: 2,
			}
			modify(&approval)
			if err := approval.Validate(); !errors.Is(err, redrive.ErrDenied) {
				t.Fatalf("invalid authorization: %v", err)
			}
		})
	}
}
