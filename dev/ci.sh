#!/usr/bin/env bash
set -euo pipefail

action=${1:?expected a verification phase}
base=${2-}
unset GH_TOKEN
export GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS='' PYTHONDONTWRITEBYTECODE=1
tool_paths=$(python3 -IB dev/verify.py tool-path)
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
      source) retry="just verify-$action \"\$BASE_SHA\"" ;;
      pr|contracts) retry="just $action \"\$BASE_SHA\"" ;;
      images) retry="just verify-$action" ;;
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
if [[ -L $report ]]; then echo "Refusing linked reports" >&2; exit 1; fi
if [[ -e $report ]]; then
  mv "$report" "$(mktemp -d out/previous.XXXXXXXX)/reports"
fi
mkdir "$report"
python3 -IB dev/verify.py inputs "$report" "$action" "$base"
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
  git ls-files -z '*.md' | xargs -0 "$bin" --offline --include-fragments --no-progress --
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
  python3 -IB dev/verify.py test plain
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
  local notes=./tests/adoption/testdata/notes/services/notes/...
  local messaging=./tests/adoption/testdata/messaging/...
  local invitations=./tests/adoption/testdata/invitations/...
  local booking=./tests/adoption/testdata/booking/...
  local -a invitations_testdata=(
    ./tests/adoption/invitations/testdata/cmd/api/...
    ./tests/adoption/invitations/testdata/jobs/...
    ./tests/adoption/invitations/testdata/events/...
  )
  timed static just verify-tools static-inputs
  timed vet go vet ./... "${invitations_testdata[@]}"
  timed native go run ./dev/repo build
  timed linux go run ./dev/repo linux
  timed vet-foundation go vet -tags foundation ./...
  timed vet-smoke go vet -tags smoke ./... "$notes" "$messaging"
  timed vet-data go vet -tags data ./... "$notes"
  timed lint-data golangci-lint run --timeout=6m --build-tags=data ./tests/integration/... "$notes"
  timed vet-messaging go vet -tags messaging ./... "$messaging" "${invitations_testdata[@]}"
  timed lint-messaging golangci-lint run --timeout=6m --build-tags=messaging ./tests/... "$messaging" "${invitations_testdata[@]}"
  timed vet-auth go vet -tags auth ./... "$invitations" "$booking"
  timed lint-auth golangci-lint run --timeout=6m --build-tags=auth ./internal/platform/identity/... ./tests/authentication/... "$invitations" "$booking"
  timed vet-keycloak go vet -tags keycloak ./tests/authentication/keycloak/...
  timed lint-keycloak golangci-lint run --timeout=6m --build-tags=keycloak ./tests/authentication/keycloak/...
  timed test-adoption-unit go test -mod=readonly -race -count=1 "$invitations" "$booking" "${invitations_testdata[@]}"
  timed smoke-results python3 -IB tests/verification/test_smoke.py
  timed test-verification python3 -IB tests/compatibility/test_checks.py
  timed pr-selection python3 -IB tests/verification/test_pr_gate.py
  timed profiles python3 -IB tests/verification/test_profiles.py
  timed lint golangci-lint run --timeout=6m ./... "${invitations_testdata[@]}"
  timed lint-foundation golangci-lint run --timeout=6m --build-tags=foundation ./...
  timed lint-smoke golangci-lint run --timeout=6m --build-tags=smoke ./... "$notes" "$messaging"
  actionlint
  zizmor --offline --min-severity medium .github/workflows
  shellcheck dev/*.sh
  just --fmt --unstable --check
  regenerate
  python3 -IB dev/verify.py test source
}

check_contracts() {
  timed bindings python3 -IB tests/compatibility/test_bindings.py
  timed history python3 -IB tests/compatibility/test_contracts.py
  timed release python3 -IB tests/compatibility/test_release.py
  python3 -IB dev/contracts.py "$report"
}

if [[ $action == hosted || $action == pr ]]; then
  step secrets scan_checkout
  step documentation documentation
fi

if [[ $(uname -sm) == 'Linux x86_64' && $action != source && $action != contracts && $action != security ]]; then
  phase=plugins
  export DOCKER_CONFIG="$scratch/docker"
  timed plugins bash dev/tools.sh plugins
fi

case "$action" in
  contracts)
    prepare
    python3 -IB dev/bindings.py check
    step contracts check_contracts
    exit 0 ;;
  security)
    prepare
    step security scan_source
    exit 0 ;;
  images)
    prepare
    step images bash dev/images.sh verify "$report" "${3:-}"
    step security python3 -IB dev/security.py handoff "$report"
    step evidence python3 -IB dev/evidence.py images "$report"
    step reports python3 -IB dev/security.py reports "$report"
    exit 0 ;;
  source|pr|hosted|bootstrap) ;;
  *) echo 'Unknown verification phase' >&2; exit 2 ;;
esac

phase=activity
timed active-sources python3 -IB dev/verify.py active-sources "$report"
step plain plain
phase=tools
timed tools just tools
prepare
step source check_source
step contracts check_contracts
if [[ $action == source ]]; then exit 0; fi

step data python3 -IB dev/verify.py test data
phase="messaging-tools"
timed messaging-tools bash dev/tools.sh messaging
step messaging python3 -IB dev/verify.py test messaging
phase=audit-tools
timed audit-tools just audit-tools
python3 -IB dev/verify.py tools "$report"
step security scan_source
step images bash dev/images.sh verify "$report"
phase=coverage
python3 -IB dev/verify.py finish "$report"
phase=evidence
python3 -IB dev/evidence.py check "$report"
phase=reports
python3 -IB dev/security.py reports "$report"
echo "Verified $report"
