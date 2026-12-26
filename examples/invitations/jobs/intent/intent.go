package intent

import (
	"time"

	"example.com/backend/examples/invitations/internal/notice"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const (
	TemplateName      = "invitation"
	TemplateVersionV1 = 1
)

func DeliverySpec(mail notice.Mail, start time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey:     mail.DeliveryKey,
		SourceKind:      "invitation",
		SourceID:        mail.InvitationID,
		TemplateName:    TemplateName,
		TemplateVersion: TemplateVersionV1,
		SendBy:          start.Add(24 * time.Hour),
	}
}
