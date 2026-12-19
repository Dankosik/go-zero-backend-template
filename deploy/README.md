# Isolated local containers

Run `just list-targets` from the [project root](../README.md). Choose an exact service and command, then replace `S/C` below. The service name alone selects its primary command, even when it also owns workers.

```sh
just up S/C
just probe S/C
just down S/C
just smoke S/C
```

`up` runs the selected process and its declared RPC peer, if any. It checks the actual operation before returning. Repeating `up` reuses a healthy group with identical image IDs and configuration hashes. A change replaces that group. `probe` tests the running group and `down` removes it. A disposable `smoke` run uses its own group and checks startup refusals, normal operation and termination.

Concurrent starts use the [image IDs selected by their own build](../build/README.md#local-images). Interactive commands serialize access to one group. Disposable runs can probe the same target concurrently. The driver records the full application and peer container IDs for interactive use. Cleanup checks the owner, project, role, image and available container IDs before removing each process. It leaves unrelated containers, networks and volumes alone.

## What runs

The [Compose file](compose.yaml) starts the application with networking disabled. A peer and a temporary probe can join its network namespace. The only reachable addresses are inside this shared loopback network. There are no published ports or data volumes. Use `just run S/C` for direct access from the host.

The application retains its image user, entrypoint and arguments. Its only mount is a public, read-only `services/S/etc/C.yaml` at `/config/service.yaml`. The process runs as UID and GID 65532 with a read-only root filesystem, all capabilities dropped, no new privileges, one CPU, 256 MiB and 128 PIDs. Use a local Docker daemon that can bind the checkout and temporary files. Keep secrets and private credentials out of these profiles.

Each command owns `services/S/smoke/C/smoke_test.go`. Edit the tagged `TestSmoke` alongside changes to its wire contract. The [driver](../dev/smoke.sh) compiles it with `go test -c -tags smoke` for the image's Linux architecture and executes it in a separate container. The probe mounts only the test executable. No application binary is replaced. Ordinary `go test ./...` excludes these checks.

The driver checks HTTP readiness, liveness and request results, or unary RPC health and the business operation. A dependent API must survive peer loss and recover with the same peer. For a remote operation, a second run uses a controlled peer and a longer local timeout to hold a request across TERM. The probe releases the reply after the listener closes. Workers must log two fresh ticks and a final stop. A single TERM must produce exit 0 within eight seconds without an OOM kill.

During drain the probe waits for a new TCP connection to be refused. A connection can be reset while the listener closes. The probe retries that observation within the original deadline. A reset alone never proves that the listener has stopped. A failed drain reports the last phase without copying response bodies or arbitrary log lines into CI.

## Recovery

Interactive state and its lock are under `out/local/compose/<key>/`. The key hashes the physical checkout path and command ID. After a hard interruption such as SIGKILL, first verify no driver still holds the lock. Remove only that stale, empty `lock` directory. Keep `state.json`. A failed startup leaves `Starting` set until recovery.

A Docker create request can finish after the client times out. Even an empty first `docker ps` can miss a late container. Once the daemon responds, recheck `docker ps -a --no-trunc --filter label=dev.smoke.owner=OWNER` using the recorded owner. A late peer must match `Project`, `Owner`, `Peer.ImageID` and network `container:APP_ID` with the full `AppContainer` from the state. Keep the startup log for this comparison. Run `just down S/C` with the exact ID even if the command has left the plan. If Docker refused cleanup, fix the reported conflict or daemon error and retry the same command. Then run `just up S/C` again.

Docker removes a started probe when it exits. SIGKILL between creation and startup can leave a probe in the `created` state. If `down` reports a leftover, inspect `docker ps -a --no-trunc --filter label=dev.smoke.owner=OWNER` using the owner from `state.json`. Check the full probe ID from the log with `docker inspect ID`. Confirm that `dev.smoke.owner`, `dev.smoke.project` and the image match `Owner`, `Project` and `App.ImageID` in the state. Check for `dev.smoke.role=probe` and the `/probe` entrypoint. Remove only that confirmed container with `docker rm ID` and retry `just down S/C`.

Disposable runs print a random project and owner before startup. Use the same owner filter and compare each full ID, image and project with that run. After a Docker client timeout check again once the daemon responds, as a create request can finish late. The app carries `com.docker.compose.project`. The peer and temporary probes carry `dev.smoke.project` and their `dev.smoke.role` is `peer`, `startup` or `probe`. Stop and remove only confirmed containers by ID, starting with the probe and peer. On ephemeral CI runners discard the runner if ownership is uncertain. Avoid global prune and keep other projects' volumes intact.

This local environment covers stateless processes. Database provisioning, cache, messaging, observability and identity profiles remain future work. Production deployment, TLS, durable data and access policy belong to the deployment environment.
