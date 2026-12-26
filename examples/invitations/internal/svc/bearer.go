package svc

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

func requireCaller(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := identity.Caller(r.Context()); !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		next.ServeHTTP(w, r)
	})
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
	if !action.permittedBy(permissions{read: caller.ReadScope, create: caller.CreateScope}) {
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
	accountID, err := inv.db().Read(ctx, "account", func(conn *pgx.Conn) (string, error) {
		var id string
		err := conn.QueryRow(ctx, accountSQL, access.Issuer, access.Subject).Scan(&id)
		return id, err
	})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return "", ErrForbidden
		}
		return "", sourceError(ctx, err)
	}
	return accountID, nil
}
