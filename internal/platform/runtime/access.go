package local

type CallerKind string

const (
	CallerUnknown   CallerKind = "unknown"
	CallerUser      CallerKind = "user"
	CallerDelegated CallerKind = "delegated"
	CallerService   CallerKind = "service"
)

type AccessReason string

const (
	AccessAllowed           AccessReason = "allowed"
	AccessMissingCaller     AccessReason = "missing_caller"
	AccessCallerKindDenied  AccessReason = "caller_kind_denied"
	AccessPeerDenied        AccessReason = "peer_denied"
	AccessDelegationDenied  AccessReason = "delegation_denied"
	AccessActionDenied      AccessReason = "action_denied"
	AccessResourceDenied    AccessReason = "resource_denied"
	AccessReplayDenied      AccessReason = "replay_denied"
	AccessSourceUnavailable AccessReason = "source_unavailable"
	AccessSourceTimeout     AccessReason = "source_timeout"
)

func NormalizeAccess(callerKind CallerKind, reason AccessReason) (CallerKind, AccessReason, bool) {
	switch callerKind {
	case CallerUser, CallerDelegated, CallerService:
	default:
		callerKind = CallerUnknown
	}
	switch reason {
	case AccessAllowed, AccessMissingCaller, AccessCallerKindDenied, AccessPeerDenied, AccessDelegationDenied,
		AccessActionDenied, AccessResourceDenied, AccessReplayDenied, AccessSourceUnavailable, AccessSourceTimeout:
	default:
		return "", "", false
	}
	return callerKind, reason, true
}
