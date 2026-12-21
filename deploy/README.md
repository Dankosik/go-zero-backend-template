# Isolated local containers

The [protected runtime exercise](../docs/operations/README.md#protected-service-runtime) uses a separate, disposable bridge with a loopback-published HTTPS port. Its executable and synthetic credential stay outside the service inventory and the default Compose model.

The stateless Compose model below stays isolated. Database tests use a separate network owner with networking disabled. Only the selected stores, service, job and probes join its loopback. No ports are forwarded. Each job runs under its own non-root user and gets read-only mounts for its inputs. Keep the namespace owner alive until all children have exited. After interruption check exact container IDs, mount paths and network ownership before removing just those containers and their disposable volumes.

Run `just list-targets` from the [project root](../README.md). Choose an exact service and command, then replace `S/C` below. The service name alone selects its primary command, even when it also owns workers.

```sh
just up S/C
just probe S/C
just down S/C
just smoke S/C
```

`up` runs the selected process and all its declared RPC peers. It checks the actual operation before returning. Repeating `up` reuses a healthy group with identical image IDs and configuration hashes. A change replaces that group. `probe` tests the running group and `down` removes it. A disposable `smoke` run uses its own group and checks startup refusals, normal operation and termination.

Concurrent starts use the [image IDs selected by their own build](../build/README.md#local-images). Interactive commands serialize access to one group. Disposable runs can probe the same target concurrently. The driver records the full application and peer container IDs for interactive use. Cleanup checks the owner, project, role, image and available container IDs before removing each process. It leaves unrelated containers, networks and volumes alone.

Before starting a group, `smoke`, `up` and the local runtime check match the selected command and each RPC peer in `refs.json` against their own `image.json` records. The driver checks the local tag when publishing the snapshot. Startup uses the captured ID and platform even if another build moves that tag. Runtime batches also verify their temporary tags. On a mismatch, rebuild the affected command and all its peers in the same checkout. Do not repair the records by editing IDs. The local checkout and daemon must be trusted.

## Data commands

Use `just smoke S/C` after wiring a selected command. It builds the real non-root image and supplies short-lived test files under the configured `/run/` paths. The test only supports a local Docker socket and the documented loopback ports. No host database, cache, password or service identity participates. The service-owned probe must exercise an operation on a fresh installation. Provide any additional synthetic seed or access policy inside the isolated test boundary.

* With PostgreSQL, the owner is the service name. Selecting one database-backed command includes its database-backed siblings and their RPC peers. The driver starts the pinned server, checks TLS-only host authentication and provisions each owner once. The owner policy in `services/S/postgres.json` selects app and worker logins. Its absence selects app alone. A separate migration process must install at least one version before the runtime logins receive CONNECT. During image verification each sibling's packaged job runs against its recorded revision, image digest and migration manifest. Only the first can apply versions. The others must verify the installed schema and report zero changes. A local smoke run builds one temporary job per owner from current source.
* With Valkey, the driver issues a separate display credential for the service and limits its commands to GET, SET and DEL under `local:S:display:*`. It verifies the authenticated TLS exchange, a positive lifetime and the returned value. The application receives only its own secret files and the CA. A cache outage does not remove readiness in the sample.
* The test also prepares dependencies declared by an RPC peer. Stateless commands, including siblings in the same project, do not start stores. Interactive `up` and `probe` retain the stateless Compose contract. Use `just run S/C` with provisioned local resources for a long-lived data command.

## What runs

The [Compose file](compose.yaml) starts the application with networking disabled. All peers and a temporary probe can join its network namespace. The only reachable addresses are inside this shared loopback network. There are no published ports or data volumes. Use `just run S/C` for direct access from the host.

The application retains its image user, entrypoint and arguments. Its only mount is a public, read-only `services/S/etc/C.yaml` at `/config/service.yaml`. The process runs as UID and GID 65532 with a read-only root filesystem, all capabilities dropped, no new privileges, one CPU, 256 MiB and 128 PIDs. Use a local Docker daemon that can bind the checkout and temporary files. Keep secrets and private credentials out of these profiles.

Each command owns `services/S/smoke/C/smoke_test.go`. Edit the tagged `TestSmoke` alongside changes to its wire contract. The [driver](../dev/smoke.sh) compiles it with `go test -c -tags smoke` for the image's Linux architecture and executes it in a separate container. Ordinary `go test ./...` excludes these checks.

The driver starts all declared peers. It stops one at a time, verifies liveness, service-specific readiness and operation results, restarts the same container and checks recovery on the original caller. `SMOKE_PEERS` contains a JSON object mapping each command ID to its local listener. In outage mode, `SMOKE_OUTAGE` names the stopped provider. A [service-owned probe](../tests/adoption/testdata/messaging/clients/services/calculations/smoke/calculations/smoke_test.go) decides which requests still succeed. Use a safe read for optional-peer reconnection checks. A second run holds a request at every controlled peer across TERM with a longer local timeout, then releases all answers after the listener closes. Ticker workers must log two fresh ticks and a final stop. A single TERM must produce exit 0 within eight seconds without an OOM kill.

During drain the probe waits for a new TCP connection to be refused. A connection can be reset while the listener closes. The probe retries that observation within the original deadline. A reset alone never proves that the listener has stopped. A failed drain reports the last phase without copying response bodies or arbitrary log lines into CI.

## Durable workers

Declare `{"kind":"worker","mode":"durable","role":"worker"}` in `services/S/smoke/C/case.json`. The app runs before its workers. Within a role, commands run in name order. All database commands of that owner share the freshly migrated database. JetStream starts just before the first worker that needs it, so a producer must accept work while the broker is offline. Each command only receives its own credentials. The separate durable probe joins that private network and receives the command's configuration at `/config/service.yaml` and the same runtime mounts.

* In `SMOKE_MODE=effect`, exercise the business operation and assert the committed outcome or the confirmed publication against the original identity. Print the single line `SMOKE_EFFECT` only after that assertion succeeds. Tick logs cannot satisfy this check.
* For a long-running worker, check the surviving state again in `SMOKE_MODE=stopped` after TERM.
* For a bounded recovery pass, include `"once":true`. In `SMOKE_MODE=setup` prepare a known starting point. The original image must exit successfully, then the effect probe must verify a new completed pass. The driver can inspect the immutable user and container configuration after exit. Only running processes also have their live UID and GID checked.

For JetStream, provide `deploy/nats/smoke/nats.conf`, stream definitions under `streams/*.json` and durable definitions under `consumers/STREAM/*.json` in that directory. Use the NATS CLI configuration formats. Bind the server to `127.0.0.1`, set the port and storage from `$NATS_PORT` and `$NATS_STORE`, and require verified client certificates with subject mapping. Use the generated `server.pem`, `server.key` and `ca.pem` in the server directory. The driver builds the pinned Linux NATS tools on demand. For host-side checks use `bash dev/tools.sh messaging`.

Grant setup permissions to `CN=js_provisioner` with reply prefix `_INBOX.js_provisioner`. Each command uses `tls://127.0.0.1:4222` and its own `_INBOX.USER` prefix mapped to `CN=USER`. If a test needs an independent publisher or reader, place just that user's name in `services/S/smoke/C/observer`. The probe alone receives `/observer/ca.pem`, `/observer/USER.pem` and `/observer/USER.key` for this additional identity. The setup login is reserved. These disposable credentials carry no deployment authority.

## Recovery

For direct `docker create` and detached `docker run`, a late ID still fails the check. After the 20-second application limit or the two-minute store limit the driver allows up to 45 seconds for Docker to finish before checking the run's ownership labels. When Docker returns a full ID after the deadline, the driver records it for cleanup before reporting failure. Stateless Compose startup has its own 30-second limit. If the daemon remains stalled, check for late containers when it recovers.

Before changing between the single-peer and named-peer formats, run `just down S/C` with the driver that wrote each active group. Upgrade or revert the settings, command, probes and evidence readers together. Rebuild the entire group and restore its last compatible settings and images if verification fails.

Interactive state and its lock are under `out/local/compose/<key>/`. The key hashes the physical checkout path and command ID. After a hard interruption such as SIGKILL, first verify no driver still holds the lock. Remove only that stale, empty `lock` directory. Keep `state.json`. A failed startup leaves `Starting` set until recovery.

A Docker create request can finish after the client times out. Even an empty first `docker ps` can miss a late container. Once the daemon responds, recheck `docker ps -a --no-trunc --filter label=dev.smoke.owner=OWNER` using the recorded owner. For a late peer, match the project and owner, its `dev.smoke.command` label, `Peers[ID].ImageID`, the saved `Containers[ID]` when available and network `container:APP_ID`. Use the full application container ID in `Containers` from the state. Keep the startup log for this comparison. Run `just down S/C` with the exact ID even if the command has left the plan. If Docker refused cleanup, fix the reported conflict or daemon error and retry the same command. Then run `just up S/C` again.

If a Compose app appears after `down` removed the state, a new `up` refuses to replace it. Use `docker inspect` on the full container ID. Compare it with the saved ID when available and match the original startup log. Confirm `com.docker.compose.project`, `dev.smoke.owner`, `com.docker.compose.service=app`, the captured image ID, network `none` and the read-only settings mount for this checkout. Only after confirming ownership, remove the stopped container by its full ID with `docker rm ID`. Recheck for arrivals under that owner before rebuilding. If ownership is uncertain, leave the container in place.

Docker removes a started probe when it exits. SIGKILL between creation and startup can leave a probe in the `created` state. If `down` reports a leftover, inspect `docker ps -a --no-trunc --filter label=dev.smoke.owner=OWNER` using the owner from `state.json`. Check the full probe ID from the log with `docker inspect ID`. Confirm that `dev.smoke.owner`, `dev.smoke.project` and the image match `Owner`, `Project` and `App.ImageID` in the state. Check for `dev.smoke.role=probe` and the `/probe` entrypoint. Remove only that confirmed container with `docker rm ID` and retry `just down S/C`.

Disposable runs print a random project and owner before startup. Use the same owner filter and compare each full ID, image and project with that run. After a Docker client timeout check again once the daemon responds, as a create request can finish late. The Compose app carries `com.docker.compose.project`. Directly launched processes carry `dev.smoke.project`. The `dev.smoke.role` label identifies an `app`, `peer`, `startup` check, `probe`, `migration`, broker setup job (`provision`) or store (`postgres`, `valkey`, `nats`). Stop and remove only confirmed containers by ID, starting with the probe and peer. On ephemeral CI runners discard the runner if ownership is uncertain. Avoid global prune and keep other projects' volumes intact.

For a failed data smoke run inspect the recorded owner, network mode and the database volume of the matching container. Remove only those disposable containers and their own anonymous volumes, with the network owner last. A new run starts from an empty database. Preserve independently provisioned data and migration history. Production deployment, workload identities, trust, storage and recovery belong to the operator.
