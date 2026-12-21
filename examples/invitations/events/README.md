# Publish an invitation to Audit

Use this variant when another service must record that an invitation was created. The [v1 payload](api/events/invitations/events/v1/invitation_created.proto) contains only the invitation UUID. [The binding](contract/created.go) fixes the source, type, schema and subject `invitations.created.v1` on stream `INVITATIONS`. Provision the stream, a restricted publisher and the durable pull consumer `AUDIT_INVITATION_CREATED` before enabling writers. Select capacity, retention and recovery windows with the [deployment owner](../../../deploy/nats/README.md).

1. **API acceptance.** Take [the API command](cmd/api/main.go), [producer](producer/writer.go), binding and generated Go package with the platform packages `event`, `jobs/enqueue` and `outbox/record`. Adjust module imports and the [Buf mapping](buf.gen.yaml). Use the [River-enabled command](cmd/migrate/main.go) with app and worker logins. Run it from `examples/invitations`. It loads [00003_river.sql](migrations/00003_river.sql) alongside the [base migrations](../migrations/) and runs [both](verify.sql) [checks](../verify.sql) in the same read-only transaction. The API constructs the producer once and passes its insert permission check and enqueue function to [app.Run](../internal/app/server.go). Startup and readiness check the serving role's access. The winning transaction records a fresh UUIDv7 event ID, the job and its immutable binding. Roll back on any error. Recover an uncertain result with the same authorized request. The API needs no broker connection.
2. **Broker confirmation.** Run the [registered relay](worker/relay.go) with the worker pool and the [JetStream client](../../../internal/platform/jetstream/README.md)'s `Publish` method. Keep both open until the worker returns. It checks read access at startup and verifies the stored binding and current destination on each attempt. A valid PubAck supplies the stream and positive sequence. Keep unresolved jobs and [inspect evidence](../../../internal/platform/outbox/README.md) before repair.
3. **Subscriber effect.** Add [the audit table](audit/00004_invitations.sql) to the separate [Audit database](../../messaging/audit/migrations/). Supply the binding, generated package and [handler](audit/audit.go) to an [Inbox subscriber](../../../internal/platform/inbox/README.md). Check grants before pulling. Keep the logical consumer and stream generation stable across replacements. One transaction records the receipt and audit row before ACK. Preserve conflicts for reconciliation.

## Check delivery locally

With Docker and the repository toolchain, run from the root.

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH"
go test -count=1 -race -tags=integration -run '^TestInvitationDelivery$' ./examples/invitations/integration
```

[The rehearsal](../integration/delivery_test.go) starts with the same writer on a native transaction. It interrupts the relay after PubAck, advances River retries in disposable SQL, withholds the subscriber ACK after commit and sends conflicting content. The [broker fixture](../../../tests/fixtures/broker/server.go) adapts synthetic credentials and a single-node profile for this test. Verify actual rescue time, rolling upgrades and replicated delivery with the deployment owner before promotion.
