#!/usr/bin/env bash
set -euo pipefail

action=${1:?expected a verification phase}
base=${2-}
part=''
if [[ $action == hosted ]]; then
  part=$base
  base=''
  case "$part" in
    ''|source|product|finish) ;;
    *) echo 'Unknown hosted phase' >&2; exit 2 ;;
  esac
fi
export GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS='' PYTHONDONTWRITEBYTECODE=1
tool_paths=$(mise bin-paths | paste -sd: -)
export PATH="$PWD/.tools/bin:$tool_paths:$PATH"
if [[ $action == candidate ]]; then
  export REPO_CANDIDATE_ID=${3:?missing target} REPO_CANDIDATE_VERSION=${4:?missing version}
fi
unset GOOS GOARCH GOEXPERIMENT GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE
export GIT_NO_REPLACE_OBJECTS=1

[[ ! -L out ]] || { echo 'Refusing a linked output directory' >&2; exit 1; }
mkdir -p out
report=$PWD/out/reports
mkdir out/.checking || { echo 'Another check owns out/.checking' >&2; exit 1; }
phase=prepare
scratch=''
finish() {
  result=$?
  trap - EXIT
  if [[ $result != 0 ]]; then
    echo "Verification failed during $phase (exit $result)" >&2
    if [[ $phase == evidence && -f $report/checks.json ]]; then
      mv "$report/checks.json" "$report/checks.incomplete.json"
    fi
    printf '%s\n' "$phase" >out/failed-phase.txt
  fi
  if [[ -n "$scratch" ]]; then rm -r -- "$scratch"; fi
  rmdir out/.checking
  exit "$result"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
scratch=$(mktemp -d)
export REPO_SCRATCH="$scratch"
if [[ $(uname -sm) == 'Linux x86_64' && $action != source && $action != contracts && $action != security ]]; then
  export DOCKER_CONFIG="$scratch/docker"
  bash dev/tools.sh plugins
fi
for prior in reports candidate; do
  if [[ $prior == candidate && $action != candidate ]]; then continue; fi
  if [[ -L out/$prior ]]; then echo "Refusing linked $prior" >&2; exit 1; fi
  if [[ -e out/$prior ]]; then
    mv "out/$prior" "$(mktemp -d out/previous.XXXXXXXX)/$prior"
  fi
done
mkdir "$report"
python3 -IB dev/verify.py inputs "$report" "$action" "$base"
mode=$(jq -er .mode "$report/inputs.json")
step() {
  phase=$1
  shift
  echo "Checking $phase"
  "$@"
  printf '%s\n' "$phase" >>"$scratch/phases"
}

plain() {
  go build -mod=readonly ./...
  python3 -IB dev/verify.py test "$mode" plain
}

prepare() {
  go run ./dev/repo list --json >"$report/plan.json"
  jq -e '.targets | length > 0' "$report/plan.json" >/dev/null
}

check_source() {
  just static
  go run ./dev/repo build
  if [[ $part != source ]]; then go run ./dev/repo linux; fi
  go vet -tags foundation ./...
  go vet -tags smoke ./...
  golangci-lint run --timeout=6m ./...
  golangci-lint run --timeout=6m --build-tags=foundation ./...
  actionlint
  zizmor --offline --min-severity medium .github/workflows
  shellcheck dev/*.sh
  just --fmt --unstable --check
  just generate
  git diff --exit-code --quiet HEAD
  just generate
  git diff --exit-code --quiet HEAD
  python3 -IB dev/verify.py test "$mode" source
}

case "$action" in
  contracts|security|images|product)
    prepare
    case "$action" in
      contracts) go run ./dev/generator check; step contracts python3 -IB dev/contracts.py "$report" ;;
      security) step security python3 -IB dev/security.py source "$report" ;;
      images) step images bash dev/images.sh verify "$report" ;;
      product) [[ $mode == template ]]; step product bash dev/product.sh "$report" ;;
    esac
    exit 0 ;;
  source|pr|hosted|candidate|bootstrap) ;;
  *) echo 'Unknown verification phase' >&2; exit 2 ;;
esac

publish_part() {
  phase=reports
  cp "$scratch/phases" "$report/"
  python3 -IB dev/security.py reports "$report"
  exit 0
}

if [[ $part == product ]]; then
  if [[ $mode == template ]]; then
    step product bash dev/product.sh "$report"
  else
    touch "$scratch/phases"
  fi
  publish_part
fi

if [[ $part != finish ]]; then step plain plain; fi
phase=tools
just tools
prepare
if [[ $action == candidate ]]; then
  jq -e --arg id "${3:?missing target}" '.targets | any(.id == $id)' "$report/plan.json" >/dev/null
  [[ ${4:?missing version} =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || exit 2
fi
if [[ $part == finish ]]; then
  phase="join"
  for producer in source product; do
    cmp "$report/inputs.json" "out/$producer/inputs.json"
  done
  cmp "$report/plan.json" out/source/plan.json
  cp out/source/{plain,source}.json "$scratch/"
  cp out/source/compatibility.json "$report/"
  cat out/source/phases out/product/phases >"$scratch/phases"
  if [[ $mode == template ]]; then cp out/product/product.json "$report/"; fi
  phase=linux
  go run ./dev/repo linux
else
  step source check_source
  step contracts python3 -IB dev/contracts.py "$report"
  if [[ $part == source ]]; then
    cp "$scratch"/{plain,source}.json "$report/"
    publish_part
  fi
fi
if [[ $action == source ]]; then exit 0; fi

phase=audit-tools
just audit-tools
python3 -IB dev/verify.py tools "$report"
if [[ $mode == template && $part != finish ]]; then step product bash dev/product.sh "$report"; fi
step security python3 -IB dev/security.py source "$report"
step images bash dev/images.sh verify "$report"
phase=coverage
python3 -IB dev/verify.py finish "$report"
phase=evidence
python3 -IB dev/evidence.py check "$report"
if [[ $action == candidate ]]; then
  phase=seal
  python3 -IB dev/evidence.py seal "$report" "$3" "$4"
  python3 -IB dev/evidence.py verify "$PWD/out/candidate"
  python3 -IB dev/security.py reports "$PWD/out/candidate"
  echo "Sealed $PWD/out/candidate"
fi
phase=reports
python3 -IB dev/security.py reports "$report"
echo "Verified $report"
