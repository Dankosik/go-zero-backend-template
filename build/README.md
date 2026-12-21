# Build a command

Run these commands at the repository root.

```sh
docker build -f build/Dockerfile -t standalone .
docker build -f build/Dockerfile --build-arg TARGET=./examples/invitations/cmd/api -t invitations .
bash dev/smoke_image.sh
```

The default image runs Standalone as UID and GID 65532. The smoke check mounts its [configuration](../examples/standalone/etc/standalone.yaml) read-only and shares the isolated loopback network with a probe. It checks readiness, HTTP responses, logs and exit after SIGTERM. It publishes no ports.

Copy the Dockerfile and [context rules](../.dockerignore) into a product. Set `TARGET=./cmd/api` for a root command. Mount configuration at `/config/service.yaml` or pass the command's own arguments. Supply runtime credentials separately. Match the builder to the product's Go version. The build downloads and verifies modules before compiling offline.

The product owner supplies release metadata, runtime settings, deployment checks and recovery procedures. See [handoff](../docs/decisions/007-release.md).
