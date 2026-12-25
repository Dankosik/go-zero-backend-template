package logic

import (
	"net/http"

	"example.com/backend/examples/standalone/internal/api"
	"example.com/backend/internal/platform/web"
)

func Double(req api.DoubleRequest) (api.DoubleResponse, error) {
	if req.Value == nil {
		return api.DoubleResponse{}, web.StatusError(http.StatusBadRequest)
	}

	return api.DoubleResponse{Result: int64(*req.Value) * 2}, nil
}
