package peer

import (
	"context"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	writeOutcomeHeader = "write-outcome"
	outcomeUncommitted = "uncommitted"
)

func MarkUncommitted(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(writeOutcomeHeader, outcomeUncommitted))
}

func Uncommitted(trailer metadata.MD) bool {
	return slices.Contains(trailer.Get(writeOutcomeHeader), outcomeUncommitted)
}
