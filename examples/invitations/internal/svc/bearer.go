package svc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

func requireCaller(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := identity.Caller(r.Context()); !ok {
			web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		next(w, r)
	}
}

func NewServiceContext(maxBytes int64, teamID string, inv Invitations) (*ServiceContext, error) {
	if maxBytes <= 0 || !strict.ValidUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations requires a body limit, team and database")
	}
	return &ServiceContext{
		MaxBytes: maxBytes,
		Auth:     requireCaller,
		Authorize: func(ctx context.Context, action Action) (Actor, error) {
			access, ok := identity.Caller(ctx)
			if !ok {
				return Actor{}, ErrMissingCaller
			}
			caller := Caller{
				Kind: User, TeamID: teamID,
				CreateScope: access.HasScope(string(CreateInvitation)),
				ReadScope:   access.HasScope(string(GetInvitation)),
			}
			return inv.AuthorizeCaller(ctx, access, caller, action)
		},
		Create: inv.Create,
		Get:    inv.Get,
	}, nil
}

func (inv Invitations) AuthorizeCaller(ctx context.Context, access identity.Access, caller Caller, action Action) (Actor, error) {
	if !action.permittedBy(caller.CreateScope, caller.ReadScope) {
		return Actor{}, ErrForbidden
	}
	accountID, err := inv.resolveAccount(ctx, access)
	if err != nil {
		return Actor{}, err
	}
	caller.AccountID = accountID
	actor, err := caller.Candidate(action)
	if err != nil {
		return Actor{}, err
	}
	member, err := ReadMembership(ctx, inv.DB, actor)
	if err != nil {
		return Actor{}, err
	}
	if !member.Allows(action) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (inv Invitations) resolveAccount(parent context.Context, access identity.Access) (string, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := inv.db()
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return "", sourceError(ctx, err)
	}
	defer conn.Release()
	start := time.Now()
	var accountID string
	err = conn.QueryRow(ctx, accountSQL, access.Issuer, access.Subject).Scan(&accountID)
	conn.Release()
	if err = db.Observe(ctx, "account", start, err); err != nil {
		if errors.Is(err, ErrNotFound) {
			return "", ErrForbidden
		}
		return "", sourceError(ctx, err)
	}
	return accountID, nil
}
