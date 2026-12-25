package types

type DoubleRequest struct {
	Value *int32 `json:"value"`
}

type DoubleResponse struct {
	Result int64 `json:"result"`
}
