package local

import "github.com/zeromicro/go-zero/core/logx"

func NormalizeAccess(callerKind, reason string) (string, string, bool) {
	switch callerKind {
	case "user", "delegated", "service":
	default:
		callerKind = "unknown"
	}
	switch reason {
	case "allowed", "missing_caller", "caller_kind_denied", "peer_denied", "delegation_denied",
		"action_denied", "resource_denied", "replay_denied", "source_unavailable", "source_timeout":
	default:
		return "", "", false
	}
	return callerKind, reason, true
}

func AccessFields(callerKind, reason string) []logx.LogField {
	kind, normalized, ok := NormalizeAccess(callerKind, reason)
	if !ok {
		return nil
	}
	return []logx.LogField{logx.Field("caller_kind", kind), logx.Field("access_reason", normalized)}
}
