package intent

import (
	"time"

	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const (
	TemplateName      = "invitation"
	TemplateVersionV1 = 1
)

func DeliverySpec(id string, start time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey:     "invitation:" + id,
		SourceKind:      "invitation",
		SourceID:        id,
		TemplateName:    TemplateName,
		TemplateVersion: TemplateVersionV1,
		SendBy:          start.Add(24 * time.Hour),
	}
}
