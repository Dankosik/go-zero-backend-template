package reconcile

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
)

func TestCheckPoolMapsCustomAccessErrorAndPreservesCancel(t *testing.T) {
	t.Parallel()
	cmd := Command{Owner: "svc", Stream: "EVENTS", Filter: "events.v1"}
	if err := cmd.checkPool(t.Context(), nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("checkPool(nil, default) = %v, want ErrAccess", err)
	}
	customErr := errors.New("custom_access_failed")
	cmd.AccessError = customErr
	if err := cmd.checkPool(t.Context(), nil); !errors.Is(err, customErr) {
		t.Fatalf("checkPool(nil, AccessError) = %v, want %v", err, customErr)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := cmd.checkPool(canceled, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("checkPool(canceled) = %v, want context.Canceled", err)
	}
}

type walkStubStream struct {
	js.Stream
	getMsg func(context.Context, uint64, ...js.GetMsgOpt) (*js.RawStreamMsg, error)
}

func (s walkStubStream) GetMsg(ctx context.Context, seq uint64, opts ...js.GetMsgOpt) (*js.RawStreamMsg, error) {
	return s.getMsg(ctx, seq, opts...)
}

func TestWalkClampsZeroFirstSequenceToOne(t *testing.T) {
	t.Parallel()
	empty := walkStubStream{
		getMsg: func(context.Context, uint64, ...js.GetMsgOpt) (*js.RawStreamMsg, error) {
			t.Fatal("GetMsg called for empty stream range [0, 0]")
			return nil, nil
		},
	}
	if err := walk(t.Context(), empty, "events.v1", 0, 0, func(*js.RawStreamMsg) error {
		t.Fatal("visit called for empty stream")
		return nil
	}); err != nil {
		t.Fatalf("walk(0, 0) = %v, want nil", err)
	}

	var requested []uint64
	single := walkStubStream{
		getMsg: func(_ context.Context, seq uint64, _ ...js.GetMsgOpt) (*js.RawStreamMsg, error) {
			requested = append(requested, seq)
			return &js.RawStreamMsg{Sequence: seq, Subject: "events.v1"}, nil
		},
	}
	visited := 0
	if err := walk(t.Context(), single, "events.v1", 0, 1, func(*js.RawStreamMsg) error {
		visited++
		return nil
	}); err != nil {
		t.Fatalf("walk(0, 1) = %v, want nil", err)
	}
	if visited != 1 || len(requested) != 1 || requested[0] != 1 {
		t.Fatalf("walk(0, 1) visited=%d requested=%v, want visited=1 requested=[1]", visited, requested)
	}
}
