package types

type CreateInvitationRequest struct {
	Email *string `json:"email"`
}

type Created struct {
	ID string `json:"id"`
}

type Invitation struct {
	ID    string `json:"id"`
	Email string `json:"email"`
}
