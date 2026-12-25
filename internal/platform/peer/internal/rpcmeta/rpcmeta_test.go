package rpcmeta_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/peer/internal/rpcmeta"
)

func TestPublicStatus(t *testing.T) {
	if got := rpcmeta.PublicStatus(nil); got != nil {
		t.Fatalf("PublicStatus(nil) = %v, want nil", got)
	}
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "grpc_status_strips_private_message",
			err:  status.Error(codes.PermissionDenied, "secret db role denied"),
			want: codes.PermissionDenied,
		},
		{
			name: "grpc_unknown_strips_private_message",
			err:  status.Error(codes.Unknown, "secret unknown detail"),
			want: codes.Unknown,
		},
		{
			name: "context_canceled",
			err:  context.Canceled,
			want: codes.Canceled,
		},
		{
			name: "context_deadline_exceeded",
			err:  context.DeadlineExceeded,
			want: codes.DeadlineExceeded,
		},
		{
			name: "wrapped_context_deadline_exceeded",
			err:  fmt.Errorf("secret query timed out: %w", context.DeadlineExceeded),
			want: codes.DeadlineExceeded,
		},
		{
			name: "wrapped_context_canceled",
			err:  fmt.Errorf("secret stream aborted: %w", context.Canceled),
			want: codes.Canceled,
		},
		{
			name: "plain_error_maps_to_unknown",
			err:  errors.New("secret sql syntax error"),
			want: codes.Unknown,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := rpcmeta.PublicStatus(tc.err)
			st, ok := status.FromError(got)
			if !ok {
				t.Fatalf("PublicStatus(%v) did not return a gRPC status: %v", tc.err, got)
			}
			if st.Code() != tc.want {
				t.Fatalf("code = %v, want %v", st.Code(), tc.want)
			}
			if st.Message() != tc.want.String() {
				t.Fatalf("message = %q, want %q", st.Message(), tc.want.String())
			}
		})
	}
}

func TestSplitFullMethod(t *testing.T) {
	for _, tc := range []struct {
		fullMethod  string
		wantService string
		wantMethod  string
	}{
		{"/pkg.Service/Method", "pkg.Service", "Method"},
		{"pkg.Service/Method", "pkg.Service", "Method"},
		{"/MethodOnly", "", "MethodOnly"},
		{"", "", ""},
		{"/pkg.Service/Nested/Method", "pkg.Service", "Nested/Method"},
	} {
		t.Run(tc.fullMethod, func(t *testing.T) {
			service, method := rpcmeta.SplitFullMethod(tc.fullMethod)
			if service != tc.wantService || method != tc.wantMethod {
				t.Fatalf("SplitFullMethod(%q) = (%q, %q), want (%q, %q)",
					tc.fullMethod, service, method, tc.wantService, tc.wantMethod)
			}
		})
	}
}
