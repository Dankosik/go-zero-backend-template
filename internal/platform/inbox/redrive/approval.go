package redrive

import (
	"errors"
	"strings"

	"example.com/backend/internal/platform/runtime/strict"
)

var ErrDenied = errors.New("recovery_denied")

type Action string

const (
	ActionInspect   Action = "inspect"
	ActionRedrive   Action = "redrive"
	ActionReconcile Action = "reconcile"
	ActionDiscard   Action = "discard"
)

type Approval struct {
	ID         string
	Actor      string
	Consumer   string
	CaseID     string
	Action     Action
	Reason     string
	Budget     int64
	AttemptID  string
	Dependents string
}

func (a Approval) Validate() error {
	if !strict.ValidUUID(a.ID) || !strict.ValidUUID(a.CaseID) || strings.TrimSpace(a.Actor) == "" ||
		strings.TrimSpace(a.Consumer) == "" || strings.TrimSpace(a.Reason) == "" {
		return ErrDenied
	}
	switch a.Action {
	case ActionInspect:
		if a.Budget == 0 && a.AttemptID == "" && a.Dependents == "" {
			return nil
		}
	case ActionRedrive:
		if a.Budget > 0 && a.AttemptID == "" && a.Dependents == "" {
			return nil
		}
	case ActionReconcile:
		if a.Budget == 0 && strict.ValidUUID(a.AttemptID) && a.Dependents == "" {
			return nil
		}
	case ActionDiscard:
		if a.Budget == 0 && a.AttemptID == "" && strings.TrimSpace(a.Dependents) != "" {
			return nil
		}
	}
	return ErrDenied
}
