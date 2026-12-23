package main

import (
	"errors"

	eventsrepair "example.com/backend/examples/invitations/events/repair"
	"example.com/backend/internal/platform/jetstream"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

func publicError(err error) error {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		return errors.New("publication_repair_commit_unknown")
	case errors.Is(err, recovery.ErrUsage):
		return recovery.ErrUsage
	case errors.Is(err, recovery.ErrApproval):
		return recovery.ErrApproval
	case errors.Is(err, recovery.ErrConfig), errors.Is(err, postgres.ErrConfig), errors.Is(err, jetstream.ErrConfig):
		return recovery.ErrConfig
	case errors.Is(err, eventsrepair.ErrAccess):
		return eventsrepair.ErrAccess
	case errors.Is(err, outboxrepair.ErrIneligible):
		return outboxrepair.ErrIneligible
	case errors.Is(err, outboxrepair.ErrHistory):
		return outboxrepair.ErrHistory
	default:
		return errors.New("publication_repair_unavailable")
	}
}

func main() {
	recovery.Main(recovery.Command[eventsrepair.Report]{
		Name:        "publication-repair",
		Usage:       "operator configuration",
		Run:         eventsrepair.Run,
		PublicError: publicError,
	})
}
