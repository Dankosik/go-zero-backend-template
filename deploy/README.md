# Isolated local containers

The stateless Compose model below stays isolated. Database tests use a separate network owner with networking disabled. Only the selected stores, service, job and probes join its loopback. No ports are forwarded. Each job runs under its own non-root user and gets read-only mounts for its inputs. Keep the namespace owner alive until all children have exited. After interruption check exact container IDs, mount paths and network ownership before removing just those containers and their disposable volumes.

Run `just list-targets` from the [project root](../README.md). Choose an exact service and command, then replace `S/C` below. The service name alone selects its primary command, even when it also owns workers.

```sh
just up S/C
just probe S/C
just down S/C
just smoke S/C
```

`up` runs the selected process and its declared RPC peer, if any. It checks the actual operation before returning. Repeating `up` reuses a healthy group with identical image IDs and configuration hashes. A change replaces that group. `probe` tests the running group and `down` removes it. A disposable `smoke` run uses its own group and checks startup refusals, normal operation and termination.

Before starting a group, `smoke`, `up` and the local runtime check match the selected command and any RPC peer in `refs.json` against their own `image.json` records. Docker must report the same ID, local tag and platform. On a mismatch, rebuild the affected command and its peer in the same checkout. Do not repair the records by editing IDs. The local checkout and daemon must be trusted.

## Data commands

Use `just smoke S/C` after wiring a selected command. It builds the real non-root image and supplies short-lived test files under the configured `/run/` paths. The test only supports a local Docker socket and the documented loopback ports. No host database, cache, password or service identity participates. The service-owned probe must exercise an operation on a fresh installation. Provide any additional synthetic seed or access policy inside the isolated test boundary.

* With PostgreSQL, the owner is the service name. The driver starts the pinned server, checks TLS-only host authentication and runs the operator SQL. A separate migration process must install at least one version before the driver grants CONNECT to the application. In candidate verification it runs the packaged job against the recorded revision, image digest and migration manifest. A local smoke run builds a temporary job from current source.
* With Valkey, the driver issues a separate display credential for the service and limits its commands to GET, SET and DEL under `local:S:display:*`. It verifies the authenticated TLS exchange, a positive lifetime and the returned value. The application receives only its own secret files and the CA. A cache outage does not remove readiness in the sample.
* The test also prepares dependencies declared by an RPC peer. Stateless commands, including siblings in the same project, do not start stores. Interactive `up` and `probe` retain the stateless Compose contract. Use `just run S/C` with provisioned local resources for a long-lived data command.

## What runs

The [Compose file](compose.yaml) starts the application with networking disabled. A peer and a temporary probe can join its network namespace. The only reachable addresses are inside this shared loopback network. There are no published ports or data volumes. Use `just run S/C` for direct access from the host.

The application retains its image user, entrypoint and arguments. Its only mount is a public, read-only `services/S/etc/C.yaml` at `/config/service.yaml`. The process runs as UID and GID 65532 with a read-only root filesystem, all capabilities dropped, no new privileges, one CPU, 256 MiB and 128 PIDs. Use a local Docker daemon that can bind the checkout and temporary files. Keep secrets and private credentials out of these profiles.

Each command owns `services/S/smoke/C/smoke_test.go`. Edit the tagged `TestSmoke` alongside changes to its wire contract. The [driver](../dev/smoke.sh) compiles it with `go test -c -tags smoke` for the image's Linux architecture and executes it in a separate container. The probe mounts only the test executable. No application binary is replaced. Ordinary `go test ./...` excludes these checks.

The driver checks HTTP readiness, liveness and request results, or unary RPC health and the business operation. A dependent API must survive peer loss and recover with the same peer. For a remote operation, a second run uses a controlled peer and a longer local timeout to hold a request across TERM. The probe releases the reply after the listener closes. Workers must log two fresh ticks and a final stop. A single TERM must produce exit 0 within eight seconds without an OOM kill.

During drain the probe waits for a new TCP connection to be refused. A connection can be reset while the listener closes. The probe retries that observation within the original deadline. A reset alone never proves that the listener has stopped. A failed drain reports the last phase without copying response bodies or arbitrary log lines into CI.

## Recovery

For direct `docker create` and detached `docker run`, a late ID still fails the check. After the 20-second application limit or the two-minute store limit the driver allows up to 45 seconds for Docker to finish before checking the run's ownership labels. Stateless Compose startup has its own 30-second limit. If the daemon remains stalled, check for late containers when it recovers.

Interactive state and its lock are under `out/local/compose/<key>/`. The key hashes the physical checkout path and command ID. If startup was interrupted, first verify no driver still holds the lock. Remove only that stale, empty `lock` directory. Run `bash dev/smoke.sh down S/C` with the exact ID even if the command has since been removed from the plan. Then run `just up S/C` again.

Disposable runs print a random project and owner before startup. After a hard interruption, inspect `docker ps -a --filter label=dev.smoke.owner=OWNER` and compare the project and full container IDs with that run. Stop and remove only confirmed containers, starting with the peer and probe. On ephemeral CI runners discard the runner if ownership is uncertain. Avoid global prune and keep other projects' volumes intact.

For a failed data smoke run inspect the recorded owner, network mode and the database volume of the matching container. Remove only those disposable containers and their own anonymous volumes, with the network owner last. A new run starts from an empty database. Preserve independently provisioned data and migration history. Production deployment, workload identities, trust, storage and recovery belong to the operator.
