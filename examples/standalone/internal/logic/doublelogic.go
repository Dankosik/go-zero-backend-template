package logic

import (
	"context"
	"net/http"

	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/examples/standalone/internal/types"
)

type DoubleLogic struct {
}

func NewDoubleLogic(ctx context.Context, s *svc.ServiceContext) *DoubleLogic {
	return &DoubleLogic{}
}

type failure int

func (f failure) Error() string   { return http.StatusText(int(f)) }
func (f failure) HTTPStatus() int { return int(f) }

func (l *DoubleLogic) Double(req *types.DoubleRequest) (*types.DoubleResponse, error) {
	if req.Value == nil {
		return nil, failure(http.StatusBadRequest)
	}

	return &types.DoubleResponse{Result: int64(*req.Value) * 2}, nil

}
