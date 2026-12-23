package invitationsrpc

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

type commitStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *commitStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestCommitFailureTrailer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		code        codes.Code
		uncommitted bool
	}{
		{"aborted", postgres.ErrCommitAborted, codes.Unavailable, true},
		{"canceled_before_commit", errors.Join(postgres.ErrCommitAborted, context.Canceled), codes.Unavailable, true},
		{"deadline_before_commit", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, true},
		{"deadline_after_dispatch", errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), codes.Internal, false},
		{"unresolved", idempotency.ErrUnresolved, codes.Internal, false},
		{"deadline_alone", context.DeadlineExceeded, codes.Internal, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := new(commitStream)
			ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
			err := rpcError(ctx, tc.err)
			if status.Code(err) != tc.code || delegation.Uncommitted(stream.trailer) != tc.uncommitted {
				t.Fatalf("got %v and trailer %v, want %s, uncommitted=%t", err, stream.trailer, tc.code, tc.uncommitted)
			}
		})
	}
}

func TestCanceledCallerBeforeCommit(t *testing.T) {
	stream := new(commitStream)
	ctx, cancel := context.WithCancel(grpc.NewContextWithServerTransportStream(t.Context(), stream))
	cancel()
	err := rpcError(ctx, errors.Join(postgres.ErrCommitAborted, context.Canceled))
	if status.Code(err) != codes.Canceled || delegation.Uncommitted(stream.trailer) {
		t.Fatalf("caller cancellation got %v and trailer %v", err, stream.trailer)
	}
}
