package peer

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/runtime"

	"github.com/zeromicro/go-zero/core/logx/logtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type captureStream struct {
	trailer metadata.MD
}

func (*captureStream) Method() string               { return "/example.Service/Read" }
func (*captureStream) SetHeader(metadata.MD) error  { return nil }
func (*captureStream) SendHeader(metadata.MD) error { return nil }
func (c *captureStream) SetTrailer(md metadata.MD) error {
	c.trailer = metadata.Join(c.trailer, md)
	return nil
}

func TestRuntimeRejectsInvalidSettingsBeforeStartup(t *testing.T) {
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxBytes: 256, MaxConcurrent: 1, TimeoutMillis: 1000}
	if _, err := NewServer("rpc", local.Config{}, func(*grpc.Server) {}); err == nil {
		t.Error("accepted missing configuration")
	}
	if _, err := NewServer("rpc", c, nil); err == nil {
		t.Error("accepted missing service registration")
	}
	if _, err := NewServer(" ", c, func(*grpc.Server) {}); err == nil {
		t.Error("accepted blank service name")
	}
	if conn, err := Connect(c, local.Peer{Target: c.ListenOn, TimeoutMillis: 250}); err == nil {
		conn.Close()
		t.Error("accepted a connection to the caller's own listener")
	}
	if Ready(t.Context(), nil) {
		t.Error("missing connection reported ready")
	}
}

func TestServerReturnsAndLogsOnlyPublicStatus(t *testing.T) {
	const private = "private-request"
	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Read"}
	for _, tc := range []struct {
		want   codes.Code
		handle grpc.UnaryHandler
	}{
		{codes.Internal, func(context.Context, any) (any, error) { panic(private) }},
		{codes.InvalidArgument, func(context.Context, any) (any, error) {
			return private, status.Error(codes.InvalidArgument, private)
		}},
		{codes.Unknown, func(context.Context, any) (any, error) { return private, errors.New(private) }},
		{codes.OK, func(ctx context.Context, _ any) (any, error) {
			ObserveAccess(ctx, "service", "allowed")
			ObserveAccess(ctx, private, private)
			return private, nil
		}},
	} {
		logs.Reset()
		reply, err := serve(t.Context(), private, info, tc.handle)
		if status.Code(err) != tc.want || err != nil && (reply != nil || strings.Contains(err.Error(), private)) {
			t.Fatalf("want safe %s, got reply %v, error %v", tc.want, reply, err)
		}
		if err == nil && reply != private {
			t.Errorf("successful reply changed: %v", reply)
		}
		var event struct{ Method, Code string }
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatalf("want one event: %v", err)
		}
		if strings.Contains(logs.String(), private) || strings.Contains(logs.String(), "access_reason") ||
			strings.Contains(logs.String(), "caller_kind") || event.Method != info.FullMethod || event.Code != tc.want.String() {
			t.Errorf("unexpected event: %s", logs.String())
		}
	}
}

func TestServerHoldsCapacityUntilExpiredHandlerExits(t *testing.T) {
	logtest.Discard(t)
	synctest.Test(t, func(t *testing.T) {
		draining := make(chan struct{})
		serve := unaryServer(1, time.Second, draining, nil)
		info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Read"}
		expired := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		lateStream := &captureStream{}
		go func() {
			_, err := serve(grpc.NewContextWithServerTransportStream(t.Context(), lateStream), nil, info, func(ctx context.Context, _ any) (any, error) {
				<-ctx.Done()
				close(expired)
				<-release
				return "late", nil
			})
			result <- err
		}()
		<-expired
		synctest.Wait()
		if len(result) != 0 {
			t.Error("returned while handler was still running")
		}
		check := func(ctx context.Context, want codes.Code, wantUncommitted bool) {
			t.Helper()
			stream := &captureStream{}
			_, err := serve(grpc.NewContextWithServerTransportStream(ctx, stream), nil, info, func(context.Context, any) (any, error) {
				if want != codes.OK {
					t.Errorf("unexpected admission, want %s", want)
				}
				return nil, nil
			})
			if status.Code(err) != want {
				t.Errorf("got %v, want %s", err, want)
			}
			gotUncommitted := len(stream.trailer.Get("write-outcome")) == 1 && stream.trailer.Get("write-outcome")[0] == "uncommitted"
			if gotUncommitted != wantUncommitted {
				t.Errorf("%s uncommitted trailer = %t, want %t (trailer=%v)", want, gotUncommitted, wantUncommitted, stream.trailer)
			}
		}
		check(t.Context(), codes.ResourceExhausted, true)
		close(release)
		if err := <-result; status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("got %v for late reply", err)
		}
		if len(lateStream.trailer.Get("write-outcome")) != 0 {
			t.Errorf("late handler expiry unexpectedly set uncommitted trailer: %v", lateStream.trailer)
		}
		check(t.Context(), codes.OK, false)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		check(ctx, codes.Canceled, false)
		close(draining)
		check(t.Context(), codes.Unavailable, true)
	})
}

func TestUnaryServerFailsClosedWhenTLSIdentityMissing(t *testing.T) {
	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, []string{"portal.test"})
	info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Write"}
	called := false
	reply, err := serve(t.Context(), nil, info, func(context.Context, any) (any, error) {
		called = true
		return "ok", nil
	})
	if called || reply != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing TLS peer admitted: called=%t reply=%v err=%v", called, reply, err)
	}
	if !strings.Contains(logs.String(), `"caller_kind":"service"`) || !strings.Contains(logs.String(), `"access_reason":"peer_denied"`) {
		t.Fatalf("expected peer_denied log, got %s", logs.String())
	}
}
