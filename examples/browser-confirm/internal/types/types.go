package types

type ConfirmRequest struct {
	Value *int32 `json:"value"`
}

type ConfirmResponse struct {
	AccountID string `json:"accountId"`
	Value     int32  `json:"value"`
}
