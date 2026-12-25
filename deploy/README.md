# Isolated local containers

Disposable local configs for `just test-integration` ([tools](../dev/README.md), [tests](../tests/README.md), [image smoke](../dev/smoke_image.sh)). Use a trusted local Docker daemon without production data or credentials; neither suite qualifies a deployment.

| File | Local role | Suite & handoff |
| --- | --- | --- |
| [`postgres.sql`](postgres.sql) | Operator, migrator, restricted logins; withhold `CONNECT` until verified | [Data](../tests/data.md) · [Migrations](../docs/operations/release.md#postgresql-artifacts) |
| [`valkey.conf`](valkey.conf) | Scoped cache credential, commands, and keys (outage leaves authoritative path up) | [Display cache](../tests/data.md#optional-display) |
| [`nats/`](nats/) | [Broker handoff](nats/README.md) & [local profile](nats/testdata/README.md); verify committed effect, publish, or receipt (ticks only show activity) | [Messaging](../tests/messaging.md) |

Operators supply real isolation, trust roots, endpoints, storage, and backups ([protected runtime](../docs/operations/README.md#protected-service-runtime)).

## Recovery

1. Confirm the test process exited (a Docker create can complete after client timeout).
2. Re-check `docker ps -a --no-trunc`; match full IDs, image, mounts, and network ownership via `docker inspect`.
3. Remove only confirmed disposable containers and their anonymous volumes in order: **probes/clients → stores → network namespace owner last**.
4. Leave unrelated volumes, shared images, uncertain resources, and external data/migration history intact; see [restore](../docs/operations/restore.md) for product databases.
