package svc

import (
	"strings"

	"github.com/google/uuid"
)

type CallerKind string

const (
	User      CallerKind = "user"
	Delegated CallerKind = "delegated"
	Service   CallerKind = "service"
)

type Caller struct {
	Kind                   CallerKind
	AccountID, TeamID      string
	CreateScope, ReadScope bool
	Peer, Delegator        string
	PeerAction             Action
}

func (c Caller) Candidate(action Action) (Actor, error) {
	switch c.Kind {
	case User:
		if c.Peer != "" || c.Delegator != "" || c.PeerAction != "" {
			return Actor{}, ErrForbidden
		}
	case Delegated:
		if c.Peer == "" || c.Peer != c.Delegator || c.PeerAction != action {
			return Actor{}, ErrForbidden
		}
	default:
		return Actor{}, ErrForbidden
	}
	actor := Actor{TenantID: c.TeamID, PrincipalID: c.AccountID}
	if !actor.valid() || !action.permittedBy(c.CreateScope, c.ReadScope) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (a Actor) valid() bool {
	return validScopeID(a.TenantID) && validScopeID(a.PrincipalID)
}

func validScopeID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

type Membership struct {
	Active, CanInvite, CanRead bool
}

func (m Membership) Allows(action Action) bool {
	return m.Active && action.permittedBy(m.CanInvite, m.CanRead)
}

func (a Action) permittedBy(create, read bool) bool {
	switch a {
	case CreateInvitation:
		return create && read
	case GetInvitation:
		return read
	default:
		return false
	}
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

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test"
}
