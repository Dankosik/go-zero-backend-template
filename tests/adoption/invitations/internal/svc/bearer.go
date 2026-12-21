package svc

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrMissingCaller = errors.New("missing verified caller")

func NewServiceContext(maxBytes int64, trust *identity.Trust, profile identity.Profile, teamID string, db *pgxpool.Pool,
	create func(ctx context.Context, actor Actor, key, email string) (types.Created, error)) (*ServiceContext, error) {
	if maxBytes <= 0 || !validScopeID(teamID) || db == nil || create == nil {
		return nil, errors.New("invitations requires a body limit, team, database and create operation")
	}
	auth, err := identity.Bearer(trust, profile, string(GetInvitation))
	if err != nil {
		return nil, err
	}
	return &ServiceContext{
		MaxBytes: maxBytes,
		Auth:     auth,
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
			if !action.permittedBy(caller.CreateScope, caller.ReadScope) {
				return Actor{}, ErrForbidden
			}
			err := db.QueryRow(ctx, accountSQL, access.Issuer, access.Subject).Scan(&caller.AccountID)
			if errors.Is(err, pgx.ErrNoRows) {
				return Actor{}, ErrForbidden
			}
			if err != nil {
				return Actor{}, sourceError(err)
			}
			actor, err := caller.Candidate(action)
			if err != nil {
				return Actor{}, err
			}
			member, err := ReadMembership(ctx, db, actor)
			if err != nil {
				return Actor{}, err
			}
			if !member.Allows(action) {
				return Actor{}, ErrForbidden
			}
			return actor, nil
		},
		Create: create,
		Get: func(ctx context.Context, actor Actor, id string) (types.Invitation, error) {
			return Get(ctx, db, actor, id)
		},
	}, nil
}
