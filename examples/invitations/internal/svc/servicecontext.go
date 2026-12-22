package svc

import (
	"context"
	"errors"
	"fmt"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
)

type Action string

const (
	CreateInvitation Action = "invitations.create"
	GetInvitation    Action = "invitations.get"
)

var (
	ErrForbidden             = errors.New("access denied")
	ErrNotFound              = errors.New("invitation not found")
	ErrInProgress            = errors.New("matching creation in progress")
	ErrInvalidReply          = errors.New("invalid dependency reply")
	ErrDependencyUnavailable = errors.New("dependency unavailable")
	ErrDependencyTimeout     = errors.New("dependency timed out")
	ErrMissingCaller         = errors.New("missing verified caller")
	ErrReplayDenied          = fmt.Errorf("invitation replay: %w", ErrForbidden)
	ErrSourceTimeout         = fmt.Errorf("permission source: %w", ErrDependencyTimeout)
	ErrSourceUnavailable     = fmt.Errorf("permission source: %w", ErrDependencyUnavailable)
)

type Actor struct {
	TenantID, PrincipalID string
}

type ServiceContext struct {
	MaxBytes  int64
	Auth      rest.Middleware
	Authorize func(context.Context, Action) (Actor, error)
	Create    func(ctx context.Context, actor Actor, key, email string) (types.Created, idempotency.Outcome, error)
	Get       func(ctx context.Context, actor Actor, id string) (types.Invitation, error)
}
