package svc

import (
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime/strict"
)

type Action string

const (
	CreateInvitation Action = "invitations.create"
	ResendInvitation Action = "invitations.resend"
	GetInvitation    Action = "invitations.get"
)

type CallerKind string

const (
	User      CallerKind = "user"
	Delegated CallerKind = "delegated"
	Service   CallerKind = "service"
)

type Caller struct {
	Kind       CallerKind
	TeamID     string
	Access     identity.Access
	Peer       string
	PeerAction Action
}

func (c Caller) permissions() permissions {
	return permissions{
		read:   c.Access.HasScope(string(GetInvitation)),
		create: c.Access.HasScope(string(CreateInvitation)),
	}
}

func (c Caller) Candidate(action Action, accountID string) (Actor, error) {
	switch c.Kind {
	case User:
		if c.Peer != "" || c.PeerAction != "" {
			return Actor{}, ErrForbidden
		}
	case Delegated:
		if c.Peer == "" || c.PeerAction != action {
			return Actor{}, ErrForbidden
		}
	default:
		return Actor{}, ErrForbidden
	}
	actor := Actor{TenantID: c.TeamID, PrincipalID: accountID}
	if !actor.valid() || !action.permittedBy(c.permissions()) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

func (a Actor) InvitationScope(action Action, key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   string(action),
		Key:         key,
	}
}

type Membership struct {
	Active, CanInvite, CanRead bool
}

func (m Membership) Allows(action Action) bool {
	return m.Active && action.permittedBy(permissions{read: m.CanRead, create: m.CanInvite})
}

type permissions struct {
	read, create bool
}

func (a Action) requirements() permissions {
	switch a {
	case GetInvitation:
		return permissions{read: true}
	case CreateInvitation, ResendInvitation:
		return permissions{read: true, create: true}
	default:
		return permissions{}
	}
}

func (a Action) RequiredScopes() []string {
	required := a.requirements()
	var scopes []string
	if required.read {
		scopes = append(scopes, string(GetInvitation))
	}
	if required.create {
		scopes = append(scopes, string(CreateInvitation))
	}
	return scopes
}

func (a Action) permittedBy(granted permissions) bool {
	required := a.requirements()
	return (required.read || required.create) &&
		(!required.read || granted.read) && (!required.create || granted.create)
}

type InvitationAccess struct {
	TeamID, CreatedBy string
	AccessRevoked     bool
}

func (m Membership) CanReadInvitation(actor Actor, target InvitationAccess) bool {
	return m.Allows(GetInvitation) && actor.valid() &&
		actor.TenantID == target.TeamID && actor.PrincipalID == target.CreatedBy &&
		!target.AccessRevoked
}

func (m Membership) allowsInvitationAction(action Action, actor Actor, target InvitationAccess) bool {
	return m.Allows(action) && m.CanReadInvitation(actor, target)
}
