package redrive

import (
	"errors"
	"strings"

	"github.com/google/uuid"
)

var ErrDenied = errors.New("recovery_denied")

const (
	ActionInspect   = "inspect"
	ActionRedrive   = "redrive"
	ActionReconcile = "reconcile"
	ActionDiscard   = "discard"
)

type Approval struct {
	ID         string
	Actor      string
	Consumer   string
	CaseID     string
	Action     string
	Reason     string
	Budget     int64
	AttemptID  string
	Dependents string
}

func (a Approval) Validate() error {
	if !validID(a.ID) || !validID(a.CaseID) || strings.TrimSpace(a.Actor) == "" ||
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
		if a.Budget == 0 && validID(a.AttemptID) && a.Dependents == "" {
			return nil
		}
	case ActionDiscard:
		if a.Budget == 0 && a.AttemptID == "" && strings.TrimSpace(a.Dependents) != "" {
			return nil
		}
	}
	return ErrDenied
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
