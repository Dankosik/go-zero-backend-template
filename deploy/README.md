# Isolated local containers

The [test guide](../tests/README.md) separates local processes, integration checks with disposable dependencies and a representative [image smoke test](../dev/smoke_image.sh). Use a trusted local Docker daemon that can bind the checkout and temporary files. Keep production credentials and data out of these exercises.

## What runs

Run `just test-integration` from the repository root with the [development tools](../dev/README.md). Integration tests run compiled programs directly or mount them into an existing runtime. The image smoke test separately exercises the [Dockerfile](../build/Dockerfile). Neither exercise qualifies a deployment.

## Data commands

* [Notes and Invitations](../tests/data.md) use disposable PostgreSQL databases, an operator, a migration job and restricted runtime logins. Review the [provisioning SQL](postgres.sql) and [migration handoff](../docs/operations/release.md#postgresql-artifacts) before applying the pattern. Withhold runtime access until the owner verifies the schema and grants.
* The [display cache](../tests/data.md#optional-display) uses a separate Valkey credential with limited commands and key scope. A cache outage leaves the authoritative path available.
* [Messaging](../tests/messaging.md) adds separate worker roles and a [disposable JetStream profile](nats/testdata/README.md). Check the committed effect, original publication or subscriber receipt after interruption. A timer tick only proves activity.

For a real service the operator supplies isolation, credentials, trust roots, approved endpoints, storage, backup and recovery. Follow the [protected runtime procedure](../docs/operations/README.md#protected-service-runtime) and [broker handoff](nats/README.md).

## Recovery

After interruption, first confirm that the original test process has exited. A Docker create request can finish after the client times out. Once the daemon responds, inspect `docker ps -a --no-trunc` again. Match full container IDs, image, mount paths and network ownership to the interrupted run with `docker inspect`.

Remove only confirmed disposable containers and their own anonymous volumes. Stop probes and clients before stores, then remove the network namespace owner last. Keep unrelated volumes and shared images intact. If ownership is uncertain, leave the resource in place. Preserve independently provisioned data and migration history. Follow the [restore procedure](../docs/operations/restore.md) for a product database.
