#!/usr/bin/env bash
set -euo pipefail

scratch=$(mktemp -d)
containers=()
cleanup() {
  local cid
  for cid in "${containers[@]}"; do
    if [[ -n "$cid" ]]; then
      docker rm -f "$cid" >/dev/null 2>&1 || true
    fi
  done
  rm -r "$scratch"
}
trap cleanup EXIT

check_image() {
  local image="$1"
  local user entrypoint cmd
  user=$(docker image inspect -f '{{.Config.User}}' "$image")
  [[ "$user" == 65532:65532 ]]
  entrypoint=$(docker image inspect -f '{{json .Config.Entrypoint}}' "$image")
  [[ "$entrypoint" == '["/app"]' ]]
  cmd=$(docker image inspect -f '{{json .Config.Cmd}}' "$image")
  [[ "$cmd" == null ]]
}

stop_clean() {
  local cid="$1"
  local state
  docker stop --signal SIGTERM --timeout 8 "$cid" >/dev/null
  state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$cid")
  [[ "$state" == 'exited 0 false' ]]
}

options=(--read-only --cap-drop=ALL --security-opt=no-new-privileges)

run_probe() {
  local test_name="$1" image="$2" cid="$3"
  shift 3
  docker run --rm "${options[@]}" --network "container:$cid" \
    --mount "type=bind,src=$scratch/probe,dst=/probe,readonly" \
    "$@" --entrypoint /probe "$image" -test.run="^${test_name}$" -test.timeout=30s -test.v | tee "$scratch/probe.log"
  grep -q "^--- PASS: $test_name (" "$scratch/probe.log"
  if grep -q -- '--- SKIP:' "$scratch/probe.log"; then return 1; fi
}

# 1. Default build (Standalone)
docker build --iidfile "$scratch/standalone.id" -f build/Dockerfile .
standalone_image=$(<"$scratch/standalone.id")
check_image "$standalone_image"
arch=$(docker image inspect -f '{{.Architecture}}' "$standalone_image")
GOWORK=off GOENV=off GOFLAGS="" GOTOOLCHAIN=local GOOS=linux GOARCH="$arch" CGO_ENABLED=0 \
  go test -c -o "$scratch/probe" ./tests/fixtures/probe/testdata/images

app=$(docker run -d "${options[@]}" --network none \
  --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" \
  "$standalone_image" -f /config/service.yaml)
containers+=("$app")
run_probe TestSmoke "$standalone_image" "$app" \
  -e SMOKE_ADDR=127.0.0.1:8082 -e SMOKE_MODE=healthy -e 'SMOKE_PEERS={}'
stop_clean "$app"
logs=$(docker logs "$app" 2>&1)
[[ "$logs" != *smoke-sensitive-probe* ]]

# 2. Representative one-shot migrator (no default -f CMD passed against its CLI contract)
docker build --iidfile "$scratch/migrate.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/invitations/cmd/migrate .
migrate_image=$(<"$scratch/migrate.id")
check_image "$migrate_image"
plan=$(docker run --rm "${options[@]}" --network none "$migrate_image" --plan)
[[ "$plan" == '{"roles":["app"]}' ]]
docker run --rm -i "${options[@]}" --network none "$migrate_image" --check <examples/invitations/migrations/00001_invitation.sql
migrate_rc=0
migrate_err=$(docker run --rm "${options[@]}" --network none "$migrate_image" 2>&1) || migrate_rc=$?
[[ "$migrate_rc" -eq 1 && "$migrate_err" == postgres_config ]]

# 3. Representative RPC pair (Quotes calling Rates over gRPC in isolated loopback namespace)
docker build --iidfile "$scratch/rates.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/rpc/rates/cmd/rates .
rates_image=$(<"$scratch/rates.id")
check_image "$rates_image"

docker build --iidfile "$scratch/quotes.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/rpc/quotes/cmd/quotes .
quotes_image=$(<"$scratch/quotes.id")
check_image "$quotes_image"

probe_quotes() {
  run_probe TestQuotes "$quotes_image" "$quotes" \
    -e SMOKE_ADDR=127.0.0.1:8080 -e "SMOKE_MODE=$1" \
    -e 'SMOKE_PEERS={"rates":"127.0.0.1:8081"}' -e SMOKE_OUTAGE=rates
}

quotes=$(docker run -d "${options[@]}" --network none \
  --mount "type=bind,src=$PWD/examples/rpc/quotes/etc/quotes.yaml,dst=/config/quotes.yaml,readonly" \
  "$quotes_image" -f /config/quotes.yaml)
containers+=("$quotes")

probe_quotes outage

rates=$(docker run -d "${options[@]}" --network "container:$quotes" \
  --mount "type=bind,src=$PWD/examples/rpc/rates/etc/rates.yaml,dst=/config/rates.yaml,readonly" \
  "$rates_image" -f /config/rates.yaml)
containers+=("$rates")

probe_quotes healthy

stop_clean "$rates"

probe_quotes outage

stop_clean "$quotes"
printf 'SMOKE IMAGES: standalone=%s migrate=%s rates=%s quotes=%s\n' \
  "$standalone_image" "$migrate_image" "$rates_image" "$quotes_image"
