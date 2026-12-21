package svc

import "strings"

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test"
}
