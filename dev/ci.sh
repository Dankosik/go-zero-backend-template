#!/usr/bin/env bash
set -euo pipefail

action=${1:?expected a verification phase}
base=${2-}
part=serial
if [[ $action == hosted ]]; then part=${CI_PART:-serial}; fi
receipt_token=${GH_TOKEN:-}
unset GH_TOKEN
export GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS='' PYTHONDONTWRITEBYTECODE=1
if [[ $action == hosted && ( ${CI_PROFILE:-} == docs || ${CI_PROFILE:-} == integrity ) ]]; then
  tool_paths=$(mise bin-paths gitleaks jq | paste -sd: -)
else
  tool_paths=$(mise bin-paths | paste -sd: -)
fi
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
    if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
      echo "Failed during $phase (exit $result)." >>"$GITHUB_STEP_SUMMARY"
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
if [[ $part != serial ]]; then
  [[ $mode == template && ( $part == product || $part == template ) ]]
  [[ $GITHUB_EVENT_NAME == schedule || $GITHUB_EVENT_NAME == workflow_dispatch ]]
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
  local archive bin
  bin=lychee
  if [[ $action == hosted ]]; then
    archive=lychee-x86_64-unknown-linux-gnu
    curl -fsSL --retry 2 --max-time 120 --proto '=https' --proto-redir '=https' \
      -o "$scratch/links.tgz" "https://github.com/lycheeverse/lychee/releases/download/lychee-v0.24.2/$archive.tar.gz"
    echo "1f4e0ef7f6554a6ed33dd7ac144fb2e1bbed98598e7af973042fc5cd43951c9a  $scratch/links.tgz" | sha256sum -c
    tar -xzf "$scratch/links.tgz" -C "$scratch" "$archive/lychee"
    bin="$scratch/$archive/lychee"
  fi
  [[ $("$bin" --version) == 'lychee 0.24.2'* ]] || { echo 'Install Lychee 0.24.2' >&2; exit 1; }
  git ls-files -z '*.md' ':!dev/templates/*' | xargs -0 "$bin" --offline --include-fragments --no-progress --
  if [[ $mode == template && $profile != docs ]]; then
    go run ./dev/generator new-project example.org/links "$scratch/links"
    python3 -IB dev/verify.py check-export "$scratch/links"
    "$bin" --offline --include-fragments --no-progress "$scratch/links/README.md" "$scratch/links/SECURITY.md"
  fi
}

plain() {
  timed build go build -mod=readonly ./...
  python3 -IB dev/verify.py test "$mode" plain
}

prepare() {
  go run ./dev/repo list --json >"$report/plan.json"
  jq -e '.targets | length > 0' "$report/plan.json" >/dev/null
}

regenerate() {
  local changes
  for pass in 1 2; do
    timed "generate-$pass" just generate
    changes=$(git status --porcelain --untracked-files=all)
    [[ -z $changes ]] || { echo "Generation changed the checkout" >&2; exit 1; }
  done
}

check_source() {
  timed static just static-inputs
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
  actionlint
  zizmor --offline --min-severity medium .github/workflows
  shellcheck dev/*.sh
  just --fmt --unstable --check
  regenerate
  python3 -IB dev/verify.py test "$mode" source
}

selected() {
  [[ +$profile+ == *+"$1"+* ]]
}

prepare_worker() (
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
  local consumer='' worker='' image_mode=check
  if [[ $profile == data ]]; then
    step migrations python3 -IB dev/migrations.py check "$(jq -er .base "$report/inputs.json")"
    step data python3 -IB dev/verify.py test "$mode" data
    return
  fi
  step inventory prepare
  step scope python3 -IB dev/verify.py scope "$report"
  if selected contracts; then
    step tools just tools
    step schema just schema
    step bindings go run ./dev/generator check
    step regeneration regenerate
  fi
  case "$profile" in
    runtime|runtime+worker|images+worker) ;;
    service) step tests python3 -IB dev/verify.py test "$mode" "$profile" ;;
    *)
      step build go build -mod=readonly ./...
      step tests python3 -IB dev/verify.py test "$mode" "$profile" ;;
  esac
  if selected contracts; then step contracts python3 -IB dev/contracts.py "$report"; fi
  if selected images; then step audit-tools just audit-tools; fi
  if selected export; then consumer='export'; fi
  if selected worker; then
    if [[ -n $consumer ]]; then
      consumer=both
    else
      if ! selected contracts; then step tools just tools; fi
      step worker prepare_worker
      worker="$scratch/links"
    fi
  fi
  if [[ -n $consumer ]]; then step consumer bash dev/product.sh "$report" "$consumer"; fi
  if selected runtime; then image_mode=runtime; fi
  if selected images || selected runtime; then
    step images bash dev/images.sh "$image_mode" "$scratch/images" "$worker"
  fi
}

profile=full
if [[ $action == hosted || $action == change ]]; then
  phase=profile
  profile=$(python3 -IB dev/verify.py profile "$report")
  if [[ $part != product ]]; then
    step secrets python3 -IB dev/security.py checkout "$report"
    if [[ $profile == integrity ]]; then exit 0; fi
    if [[ $profile == full || $profile == docs ]] || selected worker || selected export; then
      step documentation documentation
    else
      baseline=$(jq -er .base "$report/inputs.json")
      markdown=$(git diff --name-only "$baseline" HEAD -- '*.md')
      if [[ -n $markdown ]]; then step documentation documentation; fi
    fi
    if [[ $profile == docs ]]; then exit 0; fi
  fi
  if [[ $profile != full && $profile != data ]] && ! selected images && ! selected runtime && ! selected export; then
    focused
    exit 0
  fi
fi

if [[ $(uname -sm) == 'Linux x86_64' && $action != source && $action != contracts && $action != security ]]; then
  phase=plugins
  export DOCKER_CONFIG="$scratch/docker"
  timed plugins bash dev/tools.sh plugins
fi

if [[ $profile != full ]]; then
  focused
  exit 0
fi

case "$action" in
  contracts|security|images|product)
    prepare
    case "$action" in
      contracts) go run ./dev/generator check; step contracts python3 -IB dev/contracts.py "$report" ;;
      security) step security python3 -IB dev/security.py source "$report" ;;
      images)
        if [[ -d deploy/nats ]]; then timed messaging-tools bash dev/tools.sh messaging; fi
        step images bash dev/images.sh verify "$report" ;;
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

step plain plain
phase=tools
timed tools just tools
prepare
if [[ $action == candidate ]]; then
  jq -e --arg id "${3:?missing target}" '.targets | any(.id == $id)' "$report/plan.json" >/dev/null
  [[ ${4:?missing version} =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || exit 2
fi
step source check_source
step contracts python3 -IB dev/contracts.py "$report"
if [[ $action == source ]]; then exit 0; fi

if [[ $mode == template ]]; then step data python3 -IB dev/verify.py test "$mode" data; fi
if [[ -d deploy/nats ]]; then timed messaging-tools bash dev/tools.sh messaging; fi
if [[ $mode == template ]]; then step messaging python3 -IB dev/verify.py test "$mode" messaging; fi
phase=audit-tools
timed audit-tools just audit-tools
python3 -IB dev/verify.py tools "$report"
if [[ $mode == template && $part != template ]]; then step product bash dev/product.sh "$report"; fi
step security python3 -IB dev/security.py source "$report"
step images bash dev/images.sh verify "$report"
if [[ $part == template ]]; then
  phase=receipt
  [[ $mode == template && $action == hosted && -n "$receipt_token" ]]
  artifact="product-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
  export GH_TOKEN="$receipt_token"
  deadline=$((SECONDS+2400))
  while true; do
    count=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/artifacts?name=$artifact" --jq '.total_count')
    if [[ $count == 1 ]]; then break; fi
    [[ $count == 0 ]] || { echo 'Ambiguous product receipt' >&2; exit 1; }
    (( SECONDS < deadline )) || { echo 'Missing product receipt' >&2; exit 1; }
    sleep 10
  done
  gh run download "$GITHUB_RUN_ID" --repo "$GITHUB_REPOSITORY" --name "$artifact" --dir "$scratch/product"
  unset GH_TOKEN
  python3 -IB dev/verify.py join "$report"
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
