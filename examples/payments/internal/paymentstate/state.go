package paymentstate

type Status string

const (
	StatusPending    Status = "pending"
	StatusUncertain  Status = "uncertain"
	StatusProcessing Status = "processing"
	StatusSucceeded  Status = "succeeded"
	StatusDeclined   Status = "declined"
)

const ReviewCode = "payment_review"

const (
	SettlementLocal  = "local"
	SettlementEvents = "events"
)
