#!/usr/bin/env bash
set -euo pipefail

template_guides() {
  local bin=$1 profile=$2 scratch=${REPO_SCRATCH:?}
  if [[ $profile == full || $profile == generation || $profile == images ]]; then
    go run ./dev/generator new-project example.org/links "$scratch/links"
    python3 -IB dev/verify.py check-export "$scratch/links"
  else
    mkdir "$scratch/links"
    git archive HEAD build deploy docs dev | tar -xf - -C "$scratch/links"
    cp dev/templates/product.md "$scratch/links/README.md"
    cp dev/templates/product-security.md "$scratch/links/SECURITY.md"
  fi
  "$bin" --offline --include-fragments --no-progress "$scratch/links/README.md" "$scratch/links/SECURITY.md"
}

needs_docker() {
  [[ $1 == generation || $1 == images || $1 == data ]]
}

prepare_worker() (
  local scratch=${REPO_SCRATCH:?}
  cd "$scratch/links"
  export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
  go run ./dev/generator add-service clock worker
  git init -q -b main
  git add --all
  git -c user.email=checks@example.invalid -c user.name=Checks commit -qm 'Worker image input'
  mkdir "$scratch/worker"
  go run ./dev/repo list --json >"$scratch/worker/plan.json"
  jq -e '[.targets[].id] == ["clock/clock"]' "$scratch/worker/plan.json" >/dev/null
)

focused() {
  local files worker='' image_mode smoke_count shared
  local profile=$1 report=$2 scratch=${REPO_SCRATCH:?}
  if [[ $profile == data ]]; then
    local baseline
    baseline=$(jq -er .base "$report/inputs.json")
    step migrations python3 -IB dev/migrations.py check "$baseline"
    step data python3 -IB dev/verify.py test template data
    return
  fi
  files=$(gofmt -l .)
  if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
  step inventory prepare
  step scope python3 -IB dev/verify.py scope "$report"
  case "$profile" in
    contracts|generation)
      step tools just tools
      step schema just schema
      step bindings go run ./dev/generator check
      step regeneration regenerate ;;
    images)
      image_mode=$(jq -er '.image_mode | select(. == "runtime" or . == "check")' "$scratch/scope.json")
      smoke_count=$(jq -er '.smoke | length' "$scratch/scope.json")
      shared=$(jq -er '.images | contains(["*"]) | tostring' "$scratch/scope.json") ;;
    service) ;;
    *) echo "Unexpected verification profile" >&2; exit 1 ;;
  esac
  if [[ $profile != images || $smoke_count != 0 ]]; then
    if [[ $profile != service ]] || ! jq -e '.files | length > 0 and all(.[]; endswith("_test.go"))' "$scratch/scope.json" >/dev/null; then
      step build go build -mod=readonly ./...
    fi
    step tests python3 -IB dev/verify.py test template "$profile"
  fi
  if [[ $profile == contracts || $profile == generation ]]; then
    step contracts python3 -IB dev/contracts.py "$report"
  fi
  if [[ $profile == generation ]]; then
    step consumer bash dev/product.sh "$report" export
  elif [[ $profile == images ]]; then
    if [[ $image_mode == check ]]; then step audit-tools just audit-tools; fi
    if [[ $shared == true ]]; then
      step worker prepare_worker
      worker="$scratch/links"
    fi
    step images bash dev/images.sh "$image_mode" "$scratch/images" "$worker"
  fi
}

join_product() {
  local artifact deadline state count
  local report=$1 scratch=${REPO_SCRATCH:?}
  artifact="product-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
  export GH_TOKEN=${2:?Missing receipt token}
  deadline=$((SECONDS+2400))
  while true; do
    state=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/attempts/$GITHUB_RUN_ATTEMPT/jobs?per_page=100" |
      jq -er '[.jobs[] | select(.name == "isolated-product")] |
        if length == 0 then "absent"
        elif length != 1 or (.[0].run_attempt | tostring) != env.GITHUB_RUN_ATTEMPT or
             (.[0].run_id | tostring) != env.GITHUB_RUN_ID or .[0].head_sha != env.GITHUB_SHA
        then error("Unexpected isolated product job")
        elif .[0].status == "completed" then .[0].conclusion
        else "pending" end')
    case "$state" in
      success) break ;;
      pending|absent) ;;
      *) echo "Isolated product job ended with $state" >&2; exit 1 ;;
    esac
    (( SECONDS < deadline )) || { echo "Isolated product job still $state" >&2; exit 1; }
    sleep 10
  done
  count=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/artifacts?name=$artifact" --jq '.total_count')
  [[ $count == 1 ]] || { echo 'Missing or ambiguous product receipt' >&2; exit 1; }
  gh run download "$GITHUB_RUN_ID" --repo "$GITHUB_REPOSITORY" --name "$artifact" --dir "$scratch/product"
  unset GH_TOKEN
  python3 -IB dev/verify.py join "$report"
}

if [[ ${BASH_SOURCE[0]} != "$0" ]]; then return 0; fi

if [[ ${1:-} != --isolated ]]; then
  report=${1:?expected an absolute report directory}
  scope=${2:-full}
  case "$scope" in full|export) ;; *) exit 2 ;; esac
  [[ $report == /* && -d $report && ! -e $report/product.json && ! -L $report/product.json ]]
  changes=$(git status --porcelain --untracked-files=all)
  [[ $(cat dev/policy/mode) == template && -z $changes ]]
  revision=$(git rev-parse HEAD)
  stage=$(mktemp -d "${TMPDIR:-/tmp}/product.XXXXXXXX")
  stage=$(cd "$stage" && pwd -P)
  trap 'find "$stage" -type d -exec chmod u+w {} +; rm -rf -- "$stage"' EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  go run ./dev/generator new-project example.org/measure "$stage/measure"
  go run ./dev/generator new-project example.net/events "$stage/events"
  cp dev/product.sh "$stage/check.sh"
  mkdir "$stage/bin" "$stage/home" "$stage/tmp" "$stage/docker" "$stage/docker/cli-plugins" "$stage/seed"
  for tool in bash git docker mise python3; do
    ln -s "$(command -v "$tool")" "$stage/bin/$tool"
  done
  socket=$(docker context inspect --format '{{(index .Endpoints "docker").Host}}')
  [[ $socket == unix://* ]] || { echo "Product verification requires a local Docker socket" >&2; exit 1; }
  for name in buildx compose; do
    plugin=$(docker info --format '{{json .ClientInfo.Plugins}}' | jq -er --arg name "$name" '.[] | select(.Name==$name) | .Path')
    ln -s "$plugin" "$stage/docker/cli-plugins/docker-$name"
  done
  source_root=$(pwd -P)
  (
    cd "$stage"
    env -i HOME="$stage/home" TMPDIR="$stage/tmp" PATH="$stage/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
      MISE_CEILING_PATHS="$stage" \
      DOCKER_HOST="$socket" DOCKER_CONFIG="$stage/docker" GOENV=off GOWORK=off GOTOOLCHAIN=local \
      GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 REPO_GRYPE_SEED="${REPO_GRYPE_SEED:-}" \
      bash check.sh --isolated "$revision" "$source_root" "$scope"
  )
  [[ $(git rev-parse HEAD) == "$revision" ]]
  if [[ $scope == full ]]; then cp "$stage/product.json" "$report/product.json"; fi
  exit 0
fi

stage=$PWD
revision=${2:?expected template commit}
source_root=${3:?expected template path}
scope=${4:?expected verification scope}
builder=$(awk '$1=="FROM" && $2=="--platform=$BUILDPLATFORM" {print $3}' measure/build/Dockerfile)
[[ $builder =~ ^golang:[^@]+@sha256:[a-f0-9]{64}$ ]]
generation_image=$builder
if [[ $(docker version --format '{{.Server.Arch}}') != amd64 ]]; then
  generation_image=$(docker buildx imagetools inspect --raw "$builder" | python3 -c '
import hashlib, json, sys
ref, digest = sys.argv[1].split("@sha256:")
index = sys.stdin.buffer.read()
if hashlib.sha256(index).hexdigest() != digest:
    raise SystemExit("Unexpected Go builder index")
manifest, = [m for m in json.loads(index)["manifests"] if
             m["platform"]["os"] == "linux" and m["platform"]["architecture"] == "amd64"]
print(ref + "@" + manifest["digest"])
' "$builder")
fi

prepare() {
  docker run --rm -i --platform linux/amd64 --user "$(id -u):$(id -g)" \
    --cap-drop ALL --security-opt no-new-privileges --workdir /generated/src \
    --mount "type=bind,src=$PWD,dst=/generated/src" --mount "type=bind,src=$stage/seed,dst=/tmp/generation" \
    -e HOME=/tmp/generation -e GOPATH=/tmp/generation/go -e GOENV=off -e GOTOOLCHAIN=local -e GOWORK=off \
    -e GIT_CONFIG_NOSYSTEM=1 -e GIT_TERMINAL_PROMPT=0 -e GOMAXPROCS=4 \
    "$generation_image" bash -euo pipefail -s -- "$@" "$revision" "$source_root" <<'GENERATE'
module=$1 name=$2 kind=$3 revision=$4
[[ $(uname -sm) == 'Linux x86_64' && ! -e "$5/dev/product.sh" && ! -e "$5/.tools" ]]
[[ ! -e /var/run/docker.sock && ! -e /run/docker.sock && -z ${DOCKER_HOST:-} ]]
[[ ! -e .git && ! -e .tools && ! -e .env && ! -e dev/product.sh && ! -e services ]]
[[ $(cat dev/policy/mode) == product ]]
pin=$(awk '
  /^      - / {
    mise = ($2 == "uses:" && $3 ~ /^jdx\/mise-action@[a-f0-9]+$/ && length($3) == length("jdx/mise-action@") + 40)
    actions += mise
  }
  mise && /^          version: / { version = $2; versions++ }
  mise && /^          sha256: / { sha = $2; hashes++ }
  END { if (actions != 1 || versions != 1 || hashes != 1) exit 1; print version, sha }
' .github/workflows/ci.yml) || { echo "Expected one pinned mise-action toolchain" >&2; exit 1; }
read -r version sha <<<"$pin"
[[ $version =~ ^[0-9]{4}\.[0-9]{1,2}\.[0-9]+$ && $sha =~ ^[a-f0-9]{64}$ ]]
if [[ $kind == api ]]; then
  [[ -z $(ls -A "$HOME") ]]
  curl -fsSL --retry 2 --max-time 120 --proto '=https' --proto-redir '=https' \
    -o "$HOME/mise" "https://github.com/jdx/mise/releases/download/v$version/mise-v$version-linux-x64"
fi
printf '%s  %s\n' "$sha" "$HOME/mise" | sha256sum --check
chmod 0755 "$HOME/mise"
export PATH="$HOME:$PATH"
mise trust
mise install --locked just buf protoc jq
paths=$(mise bin-paths | paste -sd: -)
export PATH="$paths:$PATH"
just --show add-service >/dev/null
just --show candidate >/dev/null
for recipe in new-project verify-product migrate check-migrations migration-bundle; do
  if just --show "$recipe" >/dev/null 2>&1; then
    echo "Unexpected recipe in the minimal export: $recipe" >&2
    exit 1
  fi
done
[[ ! -e dev/migrate && ! -e dev/postgres.just && ! -e dev/migrations.py && ! -e deploy/valkey.conf ]]
[[ ! -e internal/platform/postgres && ! -e internal/platform/redis ]]
jq -e --arg revision "$revision" --arg module "$module" \
  '.=={source_commit:$revision,module:$module,generator_version:"1"}' .foundation.json >/dev/null
go mod edit -json | jq -e --arg module "$module" \
  '.Module.Path==$module and (.Replace|length)==0' >/dev/null
just tools
just verify-tools
just add-service "$name" "$kind"
git init -q -b main
git add --all
git -c user.email=adoption@example.invalid -c user.name=Adoption commit -qm "Initial product"
for pass in 1 2; do
  echo "Regeneration $pass for $module"
  just generate
  changes=$(git status --porcelain --untracked-files=all)
  [[ -z $changes ]]
done
GENERATE
  rm -r -- .tools
  git ls-files -z | python3 -c '
from pathlib import Path
import sys
for name in sys.stdin.buffer.read().split(b"\0")[:-1]:
    path = Path(name.decode())
    if path.is_symlink() or path.name == ".env" or path.suffix in (".key", ".pem"):
        raise SystemExit(f"Unexpected product path {path}")
    if any(token in name + path.read_bytes() for token in (
            b"example.com/backend", b"services/quotes/", b"services/rates/", b"rates.v1",
            b"fee_cents", b"/generated/src", b"/tmp/generation", str(Path.cwd().parent).encode(),
            sys.argv[1].encode())):
        raise SystemExit(f"Unexpected template or staging reference in {path}")
' "$source_root"
}

plain() (
  local volume
  mkdir "$stage/plain"
  git archive HEAD | tar -xf - -C "$stage/plain"
  volume=$(docker volume create)
  trap 'docker volume rm "$volume" >/dev/null' EXIT
  local args=(--rm --workdir /src --mount "type=bind,src=$stage/plain,dst=/src,readonly"
    -e GOENV=off -e GOTOOLCHAIN=local -e GOWORK=off)
  docker run "${args[@]}" -v "$volume:/go/pkg/mod" "$builder" bash -euc '
    go mod download
    go mod verify
    go mod tidy -diff
  '
  mkdir "$stage/clock"
  git -C "$stage/events" archive HEAD | tar -xf - -C "$stage/clock"
  args+=(--mount "type=bind,src=$stage/clock,dst=/clock,readonly")
  docker run "${args[@]}" --pull never --network none -v "$volume:/go/pkg/mod:ro" -e GOPROXY=off \
    "$builder" bash -euo pipefail -c '
      [[ ! -e .git && ! -e .tools && ! -e .env ]]
      for tool in goctl just protoc buf; do
        if command -v "$tool"; then exit 1; fi
      done
      require_smoke() {
        tee /tmp/probe
        [[ $(grep -c "^=== RUN   TestSmoke$" /tmp/probe) == 1 &&
           $(grep -c "^--- PASS: TestSmoke (" /tmp/probe) == 1 ]] &&
          ! grep -q -- "--- SKIP:" /tmp/probe ||
          { echo "Missing, duplicate or skipped TestSmoke in $PWD" >&2; exit 1; }
      }
      stop_service() {
        kill -TERM "$pid"
        (sleep 8; kill -KILL "$pid") &
        timer=$!
        wait "$pid"
        kill "$timer"
      }
      go build -mod=readonly ./...
      go test -mod=readonly -count=1 ./...
      go build -mod=readonly -o /tmp/meter ./services/meter/cmd/meter
      /tmp/meter &
      pid=$!
      SMOKE_MODE=healthy SMOKE_ADDR=127.0.0.1:8080 go test -mod=readonly -count=1 -tags=smoke \
        -v -run "^TestSmoke$" ./services/meter/smoke/meter | require_smoke
      stop_service
      cd /clock
      go build -mod=readonly -o /tmp/worker ./services/clock/cmd/clock
      go test -mod=readonly -tags=smoke -c -o /tmp/probe-worker ./services/clock/smoke/clock
      /tmp/worker >/tmp/events 2>&1 &
      pid=$!
      for ((i=0;i<100;i++)); do
        if [[ $(grep -c "worker tick" /tmp/events || true) -ge 2 ]]; then break; fi
        sleep 0.1
      done
      stop_service
      ((i < 100)) || { echo "Worker did not emit two ticks" >&2; exit 1; }
      SMOKE_MODE=stopped /tmp/probe-worker -test.v -test.timeout=20s -test.run "^TestSmoke$" </tmp/events | require_smoke
    '
)

cd "$stage/measure"
prepare example.org/measure meter api
cd "$stage/events"
prepare example.net/events clock worker
if [[ $(uname -sm) == 'Linux x86_64' ]]; then
  mv "$stage/seed/go" "$HOME/go"
fi
find "$stage/seed" -type d -exec chmod u+w {} +
rm -r -- "$stage/seed"
cd "$stage/measure"
plain
if [[ $scope == export ]]; then exit 0; fi
mise trust
mise install --locked
paths=$(python3 -IB dev/verify.py tool-path)
export PATH="$paths:$PATH"
just bootstrap
tested=$(git rev-parse HEAD)
jq -e --arg tested "$tested" '
  .status=="pass" and .tested==$tested and
  .phases==["plain","source","contracts","security","images"] and (.tests|length)>0
' out/reports/checks.json >/dev/null
jq -e '[.targets[].id]==["meter/meter"]' out/reports/plan.json >/dev/null
cp out/reports/images/meter/meter/image.json "$stage/meter.json"

cd "$stage/events"
mise trust
just audit-tools
export PATH="$PWD/.tools/bin:$PATH" REPO_SCRATCH="$stage/scratch"
mkdir "$stage/worker" "$REPO_SCRATCH"
go run ./dev/repo list --json >"$stage/worker/plan.json"
jq -e '[.targets[].id]==["clock/clock"]' "$stage/worker/plan.json" >/dev/null
bash dev/images.sh verify "$stage/worker"
worker=$(git rev-parse HEAD)
jq -es --arg revision "$revision" --arg tested "$tested" --arg worker "$worker" --arg image "$generation_image" '
  select(length==3) | .[0] as $api | .[1] as $job | .[2] as $probe |
  select($api.revision==$tested and $api.id=="meter/meter" and $job.revision==$worker and
    $job.id=="clock/clock" and $probe.id==$job.id and $probe.exit==0 and $probe.ref==($job.repository+"@"+$job.manifest)) |
  select([$api.manifest,$job.manifest] | all(test("^sha256:[a-f0-9]{64}$"))) |
  {status:"pass",source_commit:$revision,modules:["example.org/measure","example.net/events"],
   targets:[$api,$job] | map({id,revision,manifest}),plain:{network:"none",target:$api.id,probe:"TestSmoke"},
   generation:{platform:"linux/amd64",image:$image,mounts:["product","scratch"]}}
' "$stage/meter.json" "$stage/worker/images/clock/clock/image.json" \
  "$stage/worker/images/clock/clock/smoke.json" >"$stage/product.json"
