#!/usr/bin/env bash
set -euo pipefail

action=${1:?expected a verification phase}
base=${2-}
part=serial
if [[ $action == hosted ]]; then part=${CI_PART:-serial}; fi
receipt_token=${GH_TOKEN:-}
unset GH_TOKEN
export GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS='' PYTHONDONTWRITEBYTECODE=1
if [[ $action == candidate ]]; then
  export REPO_CANDIDATE_ID=${3:?missing target} REPO_CANDIDATE_VERSION=${4:?missing version}
  python3 -IB dev/evidence.py request "$REPO_CANDIDATE_ID" "$REPO_CANDIDATE_VERSION"
fi
case "$action:${CI_PROFILE:-}" in
  hosted:docs) tool_paths=$(python3 -IB dev/verify.py tool-path gitleaks jq lychee) ;;
  hosted:integrity) tool_paths=$(python3 -IB dev/verify.py tool-path gitleaks jq) ;;
  *) tool_paths=$(python3 -IB dev/verify.py tool-path) ;;
esac
export PATH="$PWD/.tools/bin:$tool_paths:$PATH"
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
    case "$action" in
      hosted) retry='Rerun all jobs for this revision and check the recorded base and head.' ;;
      candidate) retry="just candidate \"\$TARGET\" \"\$VERSION\" \"\$BASE_SHA\"" ;;
      change|source) retry="just verify-$action \"\$BASE_SHA\"" ;;
      pr|contracts) retry="just $action \"\$BASE_SHA\"" ;;
      images|product) retry="just verify-$action" ;;
      security|bootstrap) retry="just $action" ;;
      *) retry='Check the requested phase.' ;;
    esac
    printf 'Retry from a clean checkout: %s\n' "$retry" >&2
    if [[ $phase == evidence && -f $report/checks.json ]]; then
      mv "$report/checks.json" "$report/checks.incomplete.json"
    fi
    printf '%s\n' "$phase" >out/failed-phase.txt
    if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
      printf 'Failed during %s (exit %s). %s\n' "$phase" "$result" "$retry" >>"$GITHUB_STEP_SUMMARY"
    fi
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
if [[ $action == bootstrap && -n ${REPO_GRYPE_SEED:-} ]]; then
  [[ ! -e $REPO_GRYPE_SEED && ! -L $REPO_GRYPE_SEED ]] || { echo "Expected a new scanner seed" >&2; exit 1; }
else
  export REPO_GRYPE_SEED="$scratch/database"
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
if [[ $mode == template ]]; then
  # shellcheck source=/dev/null
  source dev/product.sh
fi
if [[ $part != serial ]]; then
  [[ $mode == template && ( $part == product || $part == template ) ]]
  [[ $GITHUB_EVENT_NAME == workflow_dispatch ]]
fi
timed() {
  local task=$1 start=$SECONDS
  shift
  echo "Start $task"
  "$@"
  echo "Finished $task in $((SECONDS-start))s"
}

step() {
  phase=$1
  shift
  echo "Checking $phase"
  timed "$phase" "$@"
  if [[ $phase != secrets && $phase != documentation ]]; then
    printf '%s\n' "$phase" >>"$scratch/phases"
  fi
  if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    echo "- Passed $phase" >>"$GITHUB_STEP_SUMMARY"
  fi
}

documentation() {
  local baseline bin version
  baseline=$(jq -r '.base // empty' "$report/inputs.json")
  if [[ -n "$baseline" ]]; then git diff --check "$baseline" HEAD -- '*.md'; fi
  bin=$(mise which lychee)
  version=$(mise current lychee)
  [[ $bin -ef $(command -v lychee) && $("$bin" --version) == "lychee $version" ]] ||
    { echo 'Run mise install --locked lychee and check PATH' >&2; exit 1; }
  git ls-files -z '*.md' ':!dev/templates/*' | xargs -0 "$bin" --offline --include-fragments --no-progress --
  if [[ $mode == template ]]; then template_guides "$bin" "$profile"; fi
}

scanned=''
scan_checkout() {
  scanned=$(python3 -IB dev/security.py checkout "$report")
}

scan_source() {
  local args=(source)
  if [[ -n $scanned ]]; then args=(source-after-checkout "$scanned"); fi
  python3 -IB dev/security.py "${args[@]}" "$report"
}

plain() {
  timed build go build -mod=readonly ./...
  python3 -IB dev/verify.py test "$mode" plain
}

messaging_tools() {
  if [[ -d deploy/nats ]]; then
    phase=messaging-tools
    timed "$phase" bash dev/tools.sh messaging
  fi
}

prepare() {
  go run ./dev/repo list --json >"$report/plan.json"
  jq -e '.targets | length > 0' "$report/plan.json" >/dev/null
}

regenerate() {
  local changes
  for pass in 1 2; do
    timed "generate-$pass" just generate
    changes=$(git status --porcelain --untracked-files=all) || return "$?"
    [[ -z $changes ]] || { echo "Generation changed the checkout" >&2; exit 1; }
  done
}

check_source() {
  if [[ $mode == template ]]; then timed smoke-results python3 -IB tests/verification/test_smoke.py; fi
  timed static just verify-tools static-inputs
  timed vet go vet ./...
  timed native go run ./dev/repo build
  timed linux go run ./dev/repo linux
  timed vet-foundation go vet -tags foundation ./...
  timed vet-smoke go vet -tags smoke ./...
  if [[ $mode == template ]]; then
    timed vet-data go vet -tags data ./...
    timed lint-data golangci-lint run --timeout=6m --build-tags=data ./tests/integration/...
    timed vet-messaging go vet -tags messaging ./... ./tests/adoption/testdata/messaging/...
    timed lint-messaging golangci-lint run --timeout=6m --build-tags=messaging ./tests/... ./tests/adoption/testdata/messaging/...
    timed test-verification python3 -IB tests/compatibility/test_checks.py
  fi
  timed lint golangci-lint run --timeout=6m ./...
  timed lint-foundation golangci-lint run --timeout=6m --build-tags=foundation ./...
  timed lint-smoke golangci-lint run --timeout=6m --build-tags=smoke ./...
  actionlint
  zizmor --offline --min-severity medium .github/workflows
  shellcheck dev/*.sh
  just --fmt --unstable --check
  if [[ $mode == template ]]; then timed profiles python3 -IB tests/verification/test_profiles.py; fi
  regenerate
  python3 -IB dev/verify.py test "$mode" source
}

profile=full
if [[ $action == hosted || $action == change || $action == pr ]]; then
  phase=profile
  if [[ $action != pr ]]; then profile=$(python3 -IB dev/verify.py profile "$report"); fi
  if [[ $part != product ]]; then
    step secrets scan_checkout
    if [[ $profile == integrity ]]; then exit 0; fi
    if [[ $profile == full || $profile == docs || $profile == generation || $profile == images ]]; then
      step documentation documentation
    else
      baseline=$(jq -er .base "$report/inputs.json")
      markdown=$(git diff --name-only "$baseline" HEAD -- '*.md')
      if [[ -n $markdown ]]; then step documentation documentation; fi
    fi
    if [[ $profile == docs ]]; then exit 0; fi
  fi
fi

if [[ $action == candidate ]]; then
  phase=target
  prepare
  jq -e --arg id "$REPO_CANDIDATE_ID" '.targets | any(.id == $id)' "$report/plan.json" >/dev/null ||
    { echo "Unknown candidate target. Run just list-targets --json" >&2; exit 2; }
fi

if { [[ $profile == full ]] || needs_docker "$profile"; } &&
    [[ $(uname -sm) == 'Linux x86_64' && $action != source && $action != contracts && $action != security ]]; then
  phase=plugins
  export DOCKER_CONFIG="$scratch/docker"
  timed plugins bash dev/tools.sh plugins
fi

if [[ $profile != full ]]; then
  phase=format
  focused "$profile" "$report"
  exit 0
fi

case "$action" in
  contracts|security|images|product)
    prepare
    case "$action" in
      contracts) go run ./dev/generator check; step contracts python3 -IB dev/contracts.py "$report" ;;
      security) step security scan_source ;;
      images) messaging_tools; step images bash dev/images.sh verify "$report" ;;
      product) [[ $mode == template ]]; step product bash dev/product.sh "$report" ;;
    esac
    exit 0 ;;
  source|pr|hosted|change|candidate|bootstrap) ;;
  *) echo 'Unknown verification phase' >&2; exit 2 ;;
esac

if [[ $part == product ]]; then
  [[ $mode == template && $action == hosted ]]
  step product bash dev/product.sh "$report"
  python3 -IB dev/security.py reports "$report"
  exit 0
fi

phase=activity
timed active-sources python3 -IB dev/verify.py active-sources "$report"
step plain plain
phase=tools
timed tools just tools
if [[ $action != candidate ]]; then prepare; fi
step source check_source
step contracts python3 -IB dev/contracts.py "$report"
if [[ $action == source ]]; then exit 0; fi

if [[ $mode == template ]]; then step data python3 -IB dev/verify.py test "$mode" data; fi
messaging_tools
if [[ $mode == template ]]; then step messaging python3 -IB dev/verify.py test "$mode" messaging; fi
phase=audit-tools
timed audit-tools just audit-tools
python3 -IB dev/verify.py tools "$report"
if [[ $mode == template && $part != template ]]; then step product bash dev/product.sh "$report"; fi
step security scan_source
step images bash dev/images.sh verify "$report"
if [[ $part == template ]]; then
  phase=receipt
  join_product "$report" "$receipt_token"
fi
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
