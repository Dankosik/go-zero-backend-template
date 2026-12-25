package mailserver

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
)

func TestMapErrorPreservesNonNotFoundDBFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
		msg  string
	}{
		{"not_found", svc.ErrNotFound, codes.NotFound, "not_found"},
		{"source_timeout", svc.ErrSourceTimeout, codes.DeadlineExceeded, "timeout"},
		{"dependency_timeout", svc.ErrDependencyTimeout, codes.DeadlineExceeded, "timeout"},
		{"source_unavailable", svc.ErrSourceUnavailable, codes.Unavailable, "dependency_unavailable"},
		{"dependency_unavailable", svc.ErrDependencyUnavailable, codes.Unavailable, "dependency_unavailable"},
		{"canceled", context.Canceled, codes.Canceled, "canceled"},
		{"unclassified_db_error", errors.New("unexpected pg scan error"), codes.Internal, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := status.Convert(mapError(t.Context(), tc.err))
			if st.Code() != tc.code || st.Message() != tc.msg {
				t.Fatalf("mapError(%v) = (%s, %q), want (%s, %q)", tc.err, st.Code(), st.Message(), tc.code, tc.msg)
			}
			if tc.code != codes.NotFound && st.Code() == codes.NotFound {
				t.Fatalf("transient/internal DB error %v mapped to NotFound", tc.err)
			}
		})
	}
}

func TestHandlerValidation(t *testing.T) {
	if _, err := NewHandler(svc.Invitations{}); err == nil {
		t.Fatal("accepted nil database pool in NewHandler")
	}
	var nilHandler *Handler
	if _, err := nilHandler.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler = %v, want Unavailable", err)
	}
	var zeroHandler Handler
	if _, err := zeroHandler.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler = %v, want Unavailable", err)
	}
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/invitations?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	h, err := NewHandler(svc.Invitations{DB: pool})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.GetInvitationMailData(t.Context(), &invitationsmailv1.GetInvitationMailDataRequest{
		InvitationId: new("019ff8c0-7248-795e-8260-53bec31e66a1"),
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing peer identity = %v, want PermissionDenied", err)
	}
}
