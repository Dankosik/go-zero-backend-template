package svc_test

import (
	"errors"
	"slices"
	"testing"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
)

const (
	policyTeam    = "32000000-0000-4000-8000-000000000001"
	policyAccount = "a1000000-0000-4000-8000-000000000002"
	policyOther   = "ab000000-0000-4000-8000-000000000003"
)

func TestInvitationCaller(t *testing.T) {
	user := svc.Caller{
		Kind: svc.User, TeamID: policyTeam,
		Access: identity.Access{Scope: "invitations.create invitations.get"},
	}
	reader := user
	reader.Access.Scope = "invitations.get"
	delegated := user
	delegated.Kind = svc.Delegated
	delegated.Peer = "portal"
	delegated.PeerAction = svc.CreateInvitation
	service := svc.Caller{Kind: svc.Service, Peer: "portal", PeerAction: svc.CreateInvitation}
	want := svc.Actor{TenantID: policyTeam, PrincipalID: policyAccount}
	for _, tt := range []struct {
		name   string
		caller svc.Caller
		action svc.Action
	}{
		{"direct", user, svc.CreateInvitation},
		{"resend", user, svc.ResendInvitation},
		{"read scope only", reader, svc.GetInvitation},
		{"delegated", delegated, svc.CreateInvitation},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.caller.Candidate(tt.action, policyAccount)
			if err != nil || got != want {
				t.Fatalf("candidate = %+v, %v, want %+v", got, err, want)
			}
		})
	}
	for _, tt := range []struct {
		name   string
		caller svc.Caller
		action svc.Action
		change func(*svc.Caller)
	}{
		{"missing caller", svc.Caller{}, svc.CreateInvitation, nil},
		{"unknown kind", user, svc.CreateInvitation, func(c *svc.Caller) { c.Kind = "other" }},
		{"unknown action", user, "invitations.delete", nil},
		{"missing team", user, svc.CreateInvitation, func(c *svc.Caller) { c.TeamID = "" }},
		{"zero team", user, svc.CreateInvitation, func(c *svc.Caller) { c.TeamID = "00000000-0000-0000-0000-000000000000" }},
		{"team alias", user, svc.CreateInvitation, func(c *svc.Caller) { c.TeamID = "B2000000-0000-4000-8000-000000000001" }},
		{"missing create scope", reader, svc.CreateInvitation, nil},
		{"resend without create scope", reader, svc.ResendInvitation, nil},
		{"resend without read scope", user, svc.ResendInvitation, func(c *svc.Caller) { c.Access.Scope = "invitations.create" }},
		{"cannot read result", user, svc.CreateInvitation, func(c *svc.Caller) { c.Access.Scope = "invitations.create" }},
		{"missing get scope", user, svc.GetInvitation, func(c *svc.Caller) { c.Access.Scope = "invitations.create" }},
		{"scope prefix", user, svc.GetInvitation, func(c *svc.Caller) { c.Access.Scope = "invitations.get_all" }},
		{"direct with peer", user, svc.CreateInvitation, func(c *svc.Caller) { c.Peer = "portal" }},
		{"direct with peer grant", user, svc.CreateInvitation, func(c *svc.Caller) { c.PeerAction = svc.CreateInvitation }},
		{"unapproved peer", delegated, svc.CreateInvitation, func(c *svc.Caller) { c.PeerAction = "" }},
		{"peer allowed another action", delegated, svc.GetInvitation, nil},
		{"no peer binding", delegated, svc.CreateInvitation, func(c *svc.Caller) { c.Peer = "" }},
		{"service only", service, svc.CreateInvitation, nil},
		{"service with user", delegated, svc.CreateInvitation, func(c *svc.Caller) { c.Kind = svc.Service }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.change != nil {
				tt.change(&tt.caller)
			}
			got, err := tt.caller.Candidate(tt.action, policyAccount)
			if !errors.Is(err, svc.ErrForbidden) || got != (svc.Actor{}) {
				t.Fatalf("candidate = %+v, %v, want no actor and forbidden", got, err)
			}
		})
	}
	for _, tt := range []struct {
		name      string
		caller    svc.Caller
		accountID string
	}{
		{"missing account", user, ""},
		{"zero account", user, "00000000-0000-0000-0000-000000000000"},
		{"account alias", user, "A1000000-0000-4000-8000-000000000002"},
		{"delegated without user", delegated, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.caller.Candidate(svc.CreateInvitation, tt.accountID)
			if !errors.Is(err, svc.ErrForbidden) || got != (svc.Actor{}) {
				t.Fatalf("candidate = %+v, %v, want no actor and forbidden", got, err)
			}
		})
	}
}

func TestInvitationRequiredScopes(t *testing.T) {
	for _, tt := range []struct {
		name   string
		action svc.Action
		want   []string
	}{
		{"read", svc.GetInvitation, []string{"invitations.get"}},
		{"create", svc.CreateInvitation, []string{"invitations.get", "invitations.create"}},
		{"resend", svc.ResendInvitation, []string{"invitations.get", "invitations.create"}},
		{"unknown", "invitations.delete", nil},
		{"zero", "", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.action.RequiredScopes()
			if !slices.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
				t.Errorf("scopes = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestInvitationMembership(t *testing.T) {
	for _, tt := range []struct {
		name        string
		member      svc.Membership
		create, get bool
	}{
		{"admin", svc.Membership{Active: true, CanInvite: true, CanRead: true}, true, true},
		{"create revoked", svc.Membership{Active: true, CanRead: true}, false, true},
		{"cannot read result", svc.Membership{Active: true, CanInvite: true}, false, false},
		{"inactive", svc.Membership{CanInvite: true, CanRead: true}, false, false},
		{"missing", svc.Membership{}, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.member.Allows(svc.CreateInvitation); got != tt.create {
				t.Errorf("create = %t, want %t", got, tt.create)
			}
			if got := tt.member.Allows(svc.GetInvitation); got != tt.get {
				t.Errorf("get = %t, want %t", got, tt.get)
			}
			if tt.member.Allows("invitations.delete") {
				t.Error("allowed unknown action")
			}
		})
	}
}

func TestInvitationVisibility(t *testing.T) {
	author := svc.Actor{TenantID: policyTeam, PrincipalID: policyAccount}
	reader := svc.Membership{Active: true, CanRead: true}
	own := svc.InvitationAccess{TeamID: policyTeam, CreatedBy: policyAccount}
	for _, tt := range []struct {
		name   string
		member svc.Membership
		actor  svc.Actor
		target svc.InvitationAccess
		want   bool
	}{
		{"author without create", reader, author, own, true},
		{"lost membership", svc.Membership{CanRead: true}, author, own, false},
		{"lost read", svc.Membership{Active: true, CanInvite: true}, author, own, false},
		{"another team", reader, author, svc.InvitationAccess{TeamID: policyOther, CreatedBy: policyAccount}, false},
		{"another author", reader, author, svc.InvitationAccess{TeamID: policyTeam, CreatedBy: policyOther}, false},
		{"revoked", reader, author, svc.InvitationAccess{TeamID: policyTeam, CreatedBy: policyAccount, AccessRevoked: true}, false},
		{"missing target", reader, author, svc.InvitationAccess{}, false},
		{"missing actor and target", reader, svc.Actor{}, svc.InvitationAccess{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.member.CanReadInvitation(tt.actor, tt.target); got != tt.want {
				t.Errorf("visible = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestInvitationRecipient(t *testing.T) {
	for _, tt := range []struct {
		email string
		want  bool
	}{
		{"alex@example.test", true},
		{"alex+invite@EXAMPLE.TEST", true},
		{"alex@outside.test", false},
		{"alex@other.example.test", false},
		{"alex@example.teſt", false},
		{"", false},
	} {
		t.Run(tt.email, func(t *testing.T) {
			if got := svc.CanInviteEmail(tt.email); got != tt.want {
				t.Errorf("allowed = %t, want %t", got, tt.want)
			}
		})
	}
}
