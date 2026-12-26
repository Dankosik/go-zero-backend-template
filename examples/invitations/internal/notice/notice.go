package notice

type Mail struct {
	InvitationID string
	DeliveryKey  string
}

func Initial(id string) Mail {
	return Mail{InvitationID: id, DeliveryKey: "invitation:" + id}
}

func Resend(invitationID, requestID string) Mail {
	return Mail{InvitationID: invitationID, DeliveryKey: "invitation:resend:" + requestID}
}
