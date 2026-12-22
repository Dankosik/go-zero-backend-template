package mailserver_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
)

func TestHandlerValidation(t *testing.T) {
	if _, err := mailserver.NewHandler(svc.Invitations{}); err == nil {
		t.Fatal("accepted nil database pool")
	}
	var nilHandler *mailserver.Handler
	if _, err := nilHandler.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler returned %v, want Unavailable", err)
	}
	var zeroHandler mailserver.Handler
	if _, err := zeroHandler.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler returned %v, want Unavailable", err)
	}
	h, err := mailserver.NewHandler(svc.Invitations{DB: &pgxpool.Pool{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{
		InvitationId: new("019ff8c0-7248-795e-8260-53bec31e66a1"),
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthenticated direct call returned %v, want PermissionDenied", err)
	}
}
