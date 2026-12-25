#!/usr/bin/env bash
set -euo pipefail

scratch=$(mktemp -d)
cleanup() {
  local cid cid_path
  shopt -s nullglob
  for cid_path in "$scratch"/cid-*; do
    cid=$(<"$cid_path")
    if [[ -n "$cid" ]]; then
      docker rm -f "$cid" >/dev/null 2>&1 || true
    fi
  done
  rm -rf "$scratch"
}
trap cleanup EXIT

record_container() {
  printf '%s\n' "$2" >"$scratch/cid-$1"
}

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
  local test_name="$1" image="$2" cid="$3" log_file="$4"
  shift 4
  docker run --rm "${options[@]}" --network "container:$cid" \
    --mount "type=bind,src=$scratch/probe,dst=/probe,readonly" \
    "$@" --entrypoint /probe "$image" -test.run="^${test_name}$" -test.timeout=30s -test.v | tee "$log_file"
  grep -q "^--- PASS: $test_name (" "$log_file"
  if grep -q -- '--- SKIP:' "$log_file"; then return 1; fi
}

# Pre-build the static probe binary concurrently with the first Docker image build,
# which warms the shared builder base, module download, and BuildKit Go cache.
arch=$(docker version --format '{{.Server.Arch}}')
(
  GOWORK=off GOENV=off GOFLAGS="" GOTOOLCHAIN=local GOOS=linux GOARCH="$arch" CGO_ENABLED=0 \
    go test -c -o "$scratch/probe" ./tests/fixtures/probe/testdata/images
) &
probe_pid=$!

docker build --iidfile "$scratch/standalone.id" -f build/Dockerfile .
wait "$probe_pid"

standalone_image=$(<"$scratch/standalone.id")
check_image "$standalone_image"
image_arch=$(docker image inspect -f '{{.Architecture}}' "$standalone_image")
[[ "$image_arch" == "$arch" ]]

# Run independent smoke suites concurrently now that the shared builder layers are warm.
(
  app=$(docker run -d "${options[@]}" --network none \
    --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" \
    "$standalone_image" -f /config/service.yaml)
  record_container standalone "$app"
  run_probe TestSmoke "$standalone_image" "$app" "$scratch/probe-standalone.log" \
    -e SMOKE_ADDR=127.0.0.1:8082 -e SMOKE_MODE=healthy -e 'SMOKE_PEERS={}'
  stop_clean "$app"
  logs=$(docker logs "$app" 2>&1)
  [[ "$logs" != *smoke-sensitive-probe* ]]
) &
standalone_pid=$!

(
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
) &
migrate_pid=$!

(
  docker build --iidfile "$scratch/rates.id" -f build/Dockerfile \
    --build-arg TARGET=./examples/rpc/rates/cmd/rates .
  rates_image=$(<"$scratch/rates.id")
  check_image "$rates_image"

  docker build --iidfile "$scratch/quotes.id" -f build/Dockerfile \
    --build-arg TARGET=./examples/rpc/quotes/cmd/quotes .
  quotes_image=$(<"$scratch/quotes.id")
  check_image "$quotes_image"

  probe_quotes() {
    run_probe TestQuotes "$quotes_image" "$quotes" "$scratch/probe-quotes-$1.log" \
      -e SMOKE_ADDR=127.0.0.1:8080 -e "SMOKE_MODE=$1" \
      -e 'SMOKE_PEERS={"rates":"127.0.0.1:8081"}' -e SMOKE_OUTAGE=rates
  }

  quotes=$(docker run -d "${options[@]}" --network none \
    --mount "type=bind,src=$PWD/examples/rpc/quotes/etc/quotes.yaml,dst=/config/quotes.yaml,readonly" \
    "$quotes_image" -f /config/quotes.yaml)
  record_container quotes "$quotes"

  probe_quotes outage

  rates=$(docker run -d "${options[@]}" --network "container:$quotes" \
    --mount "type=bind,src=$PWD/examples/rpc/rates/etc/rates.yaml,dst=/config/rates.yaml,readonly" \
    "$rates_image" -f /config/rates.yaml)
  record_container rates "$rates"

  probe_quotes healthy

  stop_clean "$rates"

  probe_quotes outage

  stop_clean "$quotes"
) &
rpc_pid=$!

failed=0
wait "$standalone_pid" || failed=1
wait "$migrate_pid" || failed=1
wait "$rpc_pid" || failed=1
[[ "$failed" -eq 0 ]]

migrate_image=$(<"$scratch/migrate.id")
rates_image=$(<"$scratch/rates.id")
quotes_image=$(<"$scratch/quotes.id")
printf 'SMOKE IMAGES: standalone=%s migrate=%s rates=%s quotes=%s\n' \
  "$standalone_image" "$migrate_image" "$rates_image" "$quotes_image"
