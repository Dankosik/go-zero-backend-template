// Package intent defines the delivery policy for invitation emails.
package intent

import (
	"time"

	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

// DeliverySpec describes the invitation email and gives it 24 hours from start to send.
func DeliverySpec(id string, start time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey:     "invitation:" + id,
		SourceKind:      "invitation",
		SourceID:        id,
		TemplateName:    "invitation",
		TemplateVersion: 1,
		SendBy:          start.Add(24 * time.Hour),
	}
}
