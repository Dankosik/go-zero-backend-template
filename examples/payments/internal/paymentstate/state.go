// Package paymentstate defines stored state shared by the Payments API and worker.
package paymentstate

// Status is the payment phase stored in app.payments.
type Status string

const (
	StatusPending    Status = "pending"
	StatusUncertain  Status = "uncertain"
	StatusProcessing Status = "processing"
	StatusSucceeded  Status = "succeeded"
	StatusDeclined   Status = "declined"
)

// ReviewCode marks a payment handed off for review.
const ReviewCode = "payment_review"
