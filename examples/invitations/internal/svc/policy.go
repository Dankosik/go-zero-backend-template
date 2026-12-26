package svc

import "example.com/backend/internal/platform/runtime/strict"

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
	Peer                   string
	PeerAction             Action
}

func (c Caller) Candidate(action Action) (Actor, error) {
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
	actor := Actor{TenantID: c.TeamID, PrincipalID: c.AccountID}
	if !actor.valid() || !action.permittedBy(c.CreateScope, c.ReadScope) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

type Membership struct {
	Active, CanInvite, CanRead bool
}

func (m Membership) Allows(action Action) bool {
	return m.Active && action.permittedBy(m.CanInvite, m.CanRead)
}

func (a Action) RequiredScopes() []string {
	switch a {
	case CreateInvitation:
		return []string{string(GetInvitation), string(CreateInvitation)}
	case GetInvitation:
		return []string{string(GetInvitation)}
	default:
		return nil
	}
}

func (a Action) permittedBy(create, read bool) bool {
	granted := map[Action]bool{CreateInvitation: create, GetInvitation: read}
	required := a.RequiredScopes()
	for _, scope := range required {
		if !granted[Action(scope)] {
			return false
		}
	}
	return len(required) > 0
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
