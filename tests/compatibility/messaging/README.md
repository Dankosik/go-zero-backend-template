# Mixed Messaging releases

[Verification plan](../../../docs/architecture/messaging/verification.md) · [Rollback window](../../../docs/decisions/007-release.md)

Run `go test -mod=readonly -tags=messaging -count=1 -run '^TestMixedMessagingReleases$' ./tests/compatibility/messaging` from the repository root with Docker and the pinned NATS tools on PATH.

The **synthetic predecessor** uses one saved build and configuration of the fixture Orders worker. It understands publication and expiry. The candidate runs the same handlers in the test process and also registers a test-only draft review job. The previous SQL writer and reader pin the v1 receipt shape. The [publication and expiry arguments](../jobs/) and [legacy event](../events/) come from stored examples. Both releases use the checkout's platform libraries.

1. Start the predecessor, observe River leadership, then stop it. Load old receipts and unfinished jobs. Park revision 2 and quarantine revision 1 in Projection before the redrive migration.
2. Expand both owner databases through the migrator. Verify the concurrent pending index on the populated Projection journal after applying the redrive migration. Replay the old 201 after expiry. Elect the candidate and check the old expiry transition and publication. Keep the new kind disabled while the subscriber has a gap.
3. Accept another order through the current writer. Roll back to the saved worker while its jobs are outstanding. Read the new reply under the app login. Check both publications on the original stream, including IDs, headers and bytes.
4. Redrive the original quarantine copy and repair its parked successor. Verify both effects and continuations. The old leader still blocks the new kind. Replace it with the qualified candidate before allowing the new write.
5. Stop that worker between enqueue and commit so the first review remains outstanding. The old registry must reject the retained kind before election. Confirm the saved executable also exits, the job is unclaimed and no effect exists. Restart the candidate, verify completion and recheck both replies and the migration journal.

The first committed review closes this rollback window. Fence incompatible writers and repair forward. Keep applied migrations and every decoder required by retained backups, jobs, receipts, pending events and quarantine.

The test controls the sole eligible worker in an isolated database. Its checks cannot fence a deployed fleet. Before promotion the owner must qualify the actual preceding digest and configuration, all eligible leaders and executors, every required subscriber and recovery reader, and the complete retention window. Stop or exclude outdated processes before enabling incompatible writes.
