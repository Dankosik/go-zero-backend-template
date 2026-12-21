package local

import "github.com/zeromicro/go-zero/core/logx"

func AccessFields(callerKind, reason string) []logx.LogField {
	switch callerKind {
	case "user", "delegated", "service":
	default:
		callerKind = "unknown"
	}
	switch reason {
	case "allowed", "missing_caller", "caller_kind_denied", "peer_denied", "delegation_denied",
		"action_denied", "resource_denied", "replay_denied", "source_unavailable", "source_timeout":
	default:
		return nil
	}
	return []logx.LogField{logx.Field("caller_kind", callerKind), logx.Field("access_reason", reason)}
}
