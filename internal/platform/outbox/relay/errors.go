package relay

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrNotAuthorized reasonError = "publication_not_authorized"
	ErrUnavailable   reasonError = "publication_unavailable"
	ErrRejected      reasonError = "publication_rejected"
	ErrUnconfirmed   reasonError = "publication_unconfirmed"
)
