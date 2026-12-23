package logic

import (
	"context"
	"net/http"

	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/examples/standalone/internal/types"
	"example.com/backend/internal/platform/web"
)

type DoubleLogic struct{}

func NewDoubleLogic(ctx context.Context, s *svc.ServiceContext) *DoubleLogic {
	return &DoubleLogic{}
}

func (*DoubleLogic) Double(req *types.DoubleRequest) (*types.DoubleResponse, error) {
	if req.Value == nil {
		return nil, web.StatusError(http.StatusBadRequest)
	}

	return &types.DoubleResponse{Result: int64(*req.Value) * 2}, nil
}
