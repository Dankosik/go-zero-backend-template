package peer_test

import (
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/peer"
)

type outcomeStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *outcomeStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestMarkUncommittedAndUncommittedTrailer(t *testing.T) {
	stream := new(outcomeStream)
	ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
	peer.MarkUncommitted(ctx)
	if got := stream.trailer.Get("write-outcome"); !slices.Equal(got, []string{"uncommitted"}) {
		t.Fatalf("MarkUncommitted trailer write-outcome = %v, want [uncommitted]", got)
	}
	if !peer.Uncommitted(stream.trailer) {
		t.Fatalf("Uncommitted(%v) = false, want true", stream.trailer)
	}

	for _, tc := range []struct {
		name    string
		trailer metadata.MD
		want    bool
	}{
		{"nil", nil, false},
		{"empty", metadata.MD{}, false},
		{"unrelated", metadata.Pairs("other", "uncommitted"), false},
		{"different_value", metadata.Pairs("write-outcome", "committed"), false},
		{"blank_value", metadata.Pairs("write-outcome", ""), false},
		{"exact", metadata.Pairs("write-outcome", "uncommitted"), true},
		{"mixed_values", metadata.Pairs("write-outcome", "other", "write-outcome", "uncommitted"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := peer.Uncommitted(tc.trailer); got != tc.want {
				t.Fatalf("Uncommitted(%v) = %t, want %t", tc.trailer, got, tc.want)
			}
		})
	}
}
