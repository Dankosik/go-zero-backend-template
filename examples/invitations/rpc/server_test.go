package invitationsrpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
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
		{"deadline_alone", context.DeadlineExceeded, codes.DeadlineExceeded, true},
		{"canceled_live", context.Canceled, codes.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := new(commitStream)
			ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
			err := rpcError(ctx, tc.err)
			if status.Code(err) != tc.code || peer.Uncommitted(stream.trailer) != tc.uncommitted {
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
	if status.Code(err) != codes.Canceled || peer.Uncommitted(stream.trailer) {
		t.Fatalf("caller cancellation got %v and trailer %v", err, stream.trailer)
	}
}

type errorInjectServer struct {
	invitationsv1.UnimplementedInvitationsServiceServer
	mu  sync.Mutex
	err error
}

func (s *errorInjectServer) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *errorInjectServer) CreateInvitation(ctx context.Context, _ *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return nil, rpcError(ctx, err)
}

func TestRPCErrorSourceAccessObservation(t *testing.T) {
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}

	stub := &errorInjectServer{}
	srv, err := peer.NewServer(local.Config{
		Profile: "local", ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, stub)
	})
	if err != nil {
		t.Fatal(err)
	}
	prevLog := slog.Default()
	slog.SetDefault(local.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prevLog) })

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	readyCtx, stopReady := context.WithTimeout(t.Context(), 3*time.Second)
	defer stopReady()
	if _, err := healthpb.NewHealthClient(conn).Check(readyCtx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatalf("rpc test server never became ready: %v", err)
	}
	client := invitationsv1.NewInvitationsServiceClient(conn)

	for _, tc := range []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantReason  string
		uncommitted bool
	}{
		{"source_timeout", svc.ErrSourceTimeout, codes.DeadlineExceeded, "source_timeout", true},
		{"source_unavailable", svc.ErrSourceUnavailable, codes.Unavailable, "source_unavailable", true},
		{"dependency_timeout", svc.ErrDependencyTimeout, codes.DeadlineExceeded, "", true},
		{"dependency_unavailable", svc.ErrDependencyUnavailable, codes.Unavailable, "", true},
		{"missing_mail_target", postgres.ErrTarget, codes.Unavailable, "", true},
		{"commit_aborted", postgres.ErrCommitAborted, codes.Unavailable, "", true},
		{"commit_aborted_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			stub.setErr(tc.err)
			var trailer metadata.MD
			_, err := client.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}, grpc.Trailer(&trailer))
			if status.Code(err) != tc.wantCode || peer.Uncommitted(trailer) != tc.uncommitted {
				t.Fatalf("CreateInvitation = (%v, trailer=%v), want code=%s uncommitted=%t", err, trailer, tc.wantCode, tc.uncommitted)
			}
			byName := oteltest.CollectMetrics(t, reader)
			if tc.wantReason == "" {
				if _, ok := byName["auth_source_errors_total"]; ok {
					t.Fatalf("unexpected auth_source_errors_total recorded for %s", tc.name)
				}
				return
			}
			var count int64
			for _, dp := range oteltest.IntSumPoints(t, byName, "auth_source_errors_total") {
				if reason, ok := dp.Attributes.Value(attribute.Key("access.reason")); ok && reason.AsString() == tc.wantReason {
					count += dp.Value
				}
			}
			if count != 1 {
				t.Fatalf("auth_source_errors_total{access.reason=%s} = %d, want 1", tc.wantReason, count)
			}
		})
	}
}
