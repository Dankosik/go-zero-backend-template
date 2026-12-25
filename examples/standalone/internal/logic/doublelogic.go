package logic

import (
	"context"
	"net/http"

	"example.com/backend/examples/standalone/internal/api"
	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/internal/platform/web"
)

type DoubleLogic struct{}

func NewDoubleLogic(ctx context.Context, s *svc.ServiceContext) *DoubleLogic {
	return &DoubleLogic{}
}

func (*DoubleLogic) Double(req *api.DoubleRequest) (*api.DoubleResponse, error) {
	if req.Value == nil {
		return nil, web.StatusError(http.StatusBadRequest)
	}

	return &api.DoubleResponse{Result: int64(*req.Value) * 2}, nil
}
