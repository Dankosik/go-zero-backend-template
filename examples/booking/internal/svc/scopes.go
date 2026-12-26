package svc

const (
	// ScopeRead is required by the common booking authentication boundary.
	ScopeRead  = "booking.read"
	scopeWrite = "booking.write"
)

// ReadScopes returns the scopes required to read reservations.
func ReadScopes() []string {
	return []string{ScopeRead}
}

// CreateScopes returns the scopes required to create a reservation, with read first.
func CreateScopes() []string {
	return []string{ScopeRead, scopeWrite}
}
