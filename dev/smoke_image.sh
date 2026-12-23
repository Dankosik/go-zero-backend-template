#!/usr/bin/env bash
set -euo pipefail

scratch=$(mktemp -d)
app=
cleanup() {
  if [[ -n "$app" ]]; then docker rm -f "$app" >/dev/null; fi
  rm -r "$scratch"
}
trap cleanup EXIT

docker build --iidfile "$scratch/id" -f build/Dockerfile .
image=$(<"$scratch/id")
user=$(docker image inspect -f '{{.Config.User}}' "$image")
[[ "$user" == 65532:65532 ]]
arch=$(docker image inspect -f '{{.Architecture}}' "$image")
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -o "$scratch/probe" ./tests/fixtures/probe/testdata/standalone

options=(--read-only --cap-drop=ALL --security-opt=no-new-privileges)
app=$(docker run -d "${options[@]}" --network none \
  --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" "$image")
docker run --rm "${options[@]}" --network "container:$app" \
  --mount "type=bind,src=$scratch/probe,dst=/probe,readonly" \
  -e SMOKE_ADDR=127.0.0.1:8082 -e SMOKE_MODE=healthy -e 'SMOKE_PEERS={}' \
  --entrypoint /probe "$image" -test.timeout=30s -test.v | tee "$scratch/probe.log"
grep -q '^--- PASS: TestSmoke (' "$scratch/probe.log"
if grep -q -- '--- SKIP:' "$scratch/probe.log"; then exit 1; fi
docker stop --signal SIGTERM --timeout 8 "$app" >/dev/null
state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$app")
[[ "$state" == 'exited 0 false' ]]
logs=$(docker logs "$app" 2>&1)
[[ "$logs" != *smoke-sensitive-probe* ]]
