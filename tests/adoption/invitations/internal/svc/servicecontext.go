package svc

import (
	"context"
	"errors"

	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/zeromicro/go-zero/rest"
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
)

type Actor struct {
	TenantID, PrincipalID string
}

type ServiceContext struct {
	MaxBytes  int64
	Auth      rest.Middleware
	Authorize func(context.Context, Action) (Actor, error)
	Create    func(ctx context.Context, actor Actor, key, email string) (types.Created, error)
	Get       func(ctx context.Context, actor Actor, id string) (types.Invitation, error)
}
