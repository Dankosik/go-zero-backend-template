package bookingrpc

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/peer"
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

func TestRPCErrorCommitClassification(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		code        codes.Code
		msg         string
		uncommitted bool
	}{
		{"commit_unknown", postgres.ErrCommitUnknown, codes.Internal, "outcome_unknown", false},
		{"commit_unknown_deadline", errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), codes.Internal, "outcome_unknown", false},
		{"unresolved_receipt", errors.Join(idempotency.ErrUnresolved, context.DeadlineExceeded), codes.Internal, "outcome_unknown", false},
		{"unclassified_error", errors.New("unexpected downstream error"), codes.Internal, "internal", true},
		{"unclassified_pg_error", &pgconn.PgError{Code: pgerrcode.CheckViolation}, codes.Internal, "internal", true},
		{"canceled_live", context.Canceled, codes.Canceled, "canceled", true},
		{"commit_aborted", postgres.ErrCommitAborted, codes.Unavailable, "dependency_unavailable", true},
		{"commit_aborted_rollback", errors.Join(postgres.ErrCommitAborted, pgx.ErrTxCommitRollback), codes.Unavailable, "dependency_unavailable", true},
		{"canceled_before_commit", errors.Join(postgres.ErrCommitAborted, context.Canceled), codes.Unavailable, "dependency_unavailable", true},
		{"deadline_before_commit", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, "timeout", true},
		{"pg_query_canceled", &pgconn.PgError{Code: pgerrcode.QueryCanceled}, codes.DeadlineExceeded, "timeout", true},
		{"acquire_timeout", postgres.ErrAcquireTimeout, codes.Unavailable, "dependency_unavailable", true},
		{"target_error", postgres.ErrTarget, codes.Unavailable, "dependency_unavailable", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := new(commitStream)
			ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
			err := rpcError(ctx, tc.err)
			st := status.Convert(err)
			if st.Code() != tc.code || st.Message() != tc.msg || peer.Uncommitted(stream.trailer) != tc.uncommitted {
				t.Fatalf("got (%s, %q) trailer=%v, want (%s, %q) uncommitted=%t", st.Code(), st.Message(), stream.trailer, tc.code, tc.msg, tc.uncommitted)
			}
		})
	}
}

func TestRPCErrorCanceledCallerBeforeCommit(t *testing.T) {
	stream := new(commitStream)
	ctx, cancel := context.WithCancel(grpc.NewContextWithServerTransportStream(t.Context(), stream))
	cancel()
	err := rpcError(ctx, errors.Join(postgres.ErrCommitAborted, context.Canceled))
	if status.Code(err) != codes.Canceled || peer.Uncommitted(stream.trailer) {
		t.Fatalf("caller cancellation got %v trailer=%v, want Canceled without uncommitted trailer", err, stream.trailer)
	}
}
