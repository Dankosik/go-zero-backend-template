package invitationsrpc

import (
	"context"
	"errors"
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
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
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
	srv, err := peer.NewServer("invitations-rpc-test", local.Config{
		Profile: "local", ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, stub)
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder := oteltest.RecordSpans(t)
	safelogtest.Discard(t)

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

	spanAttr := func(key string) string {
		t.Helper()
		spans := recorder.Ended()
		if len(spans) != 1 {
			t.Fatalf("ended spans = %d, want 1", len(spans))
		}
		for _, a := range spans[0].Attributes() {
			if a.Key == attribute.Key(key) {
				return a.Value.AsString()
			}
		}
		return ""
	}

	for _, tc := range []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantKind    string
		wantReason  string
		uncommitted bool
	}{
		{"source_timeout", svc.ErrSourceTimeout, codes.DeadlineExceeded, "delegated", "source_timeout", true},
		{"source_unavailable", svc.ErrSourceUnavailable, codes.Unavailable, "delegated", "source_unavailable", true},
		{"dependency_timeout", svc.ErrDependencyTimeout, codes.DeadlineExceeded, "", "", true},
		{"dependency_unavailable", svc.ErrDependencyUnavailable, codes.Unavailable, "", "", true},
		{"commit_aborted", postgres.ErrCommitAborted, codes.Unavailable, "", "", true},
		{"commit_aborted_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder.Reset()
			stub.setErr(tc.err)
			var trailer metadata.MD
			_, err := client.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}, grpc.Trailer(&trailer))
			if status.Code(err) != tc.wantCode || delegation.Uncommitted(trailer) != tc.uncommitted {
				t.Fatalf("CreateInvitation = (%v, trailer=%v), want code=%s uncommitted=%t", err, trailer, tc.wantCode, tc.uncommitted)
			}
			gotKind := spanAttr("access.caller_kind")
			gotReason := spanAttr("access.reason")
			if gotKind != tc.wantKind || gotReason != tc.wantReason {
				t.Fatalf("access span attrs = (%q, %q), want (%q, %q)", gotKind, gotReason, tc.wantKind, tc.wantReason)
			}
		})
	}
}
