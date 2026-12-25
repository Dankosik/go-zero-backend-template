package types

type CreateReservationRequest struct {
	Room string `json:"room"`
}

type Created struct {
	ID string `json:"id"`
}

type Reservation struct {
	ID   string `json:"id"`
	Room string `json:"room"`
}

type ReservationCount struct {
	Count int64 `json:"count"`
}
