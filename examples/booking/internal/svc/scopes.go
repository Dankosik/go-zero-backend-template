package svc

const (
	ScopeRead  = "booking.read"
	scopeWrite = "booking.write"
)

func ReadScopes() []string {
	return []string{ScopeRead}
}

func CreateScopes() []string {
	return []string{ScopeRead, scopeWrite}
}
