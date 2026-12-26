#!/usr/bin/env bash
set -euo pipefail

reports=$(mktemp -d "${MUTATION_REPORT_DIR:-${TMPDIR:-/tmp}}/mutations.XXXXXXXX")
echo "Mutation reports: $reports"
GOCOVERDIR=$(mktemp -d)
export GOCOVERDIR
trap 'rm -rf "$GOCOVERDIR"' EXIT

baseline() {
  go run ./dev/checknoskip -- go test -count=1 "$@"
}

unleash() {
  local report="$reports/$1.json" rc=0
  shift
  gremlins unleash --output "$report" "$@" || rc=$?
  if [[ ! -s $report ]]; then
    echo "Missing Gremlins report" >&2
    return 1
  fi
  jq -er '
    .verdict as $v |
    "Matched files: \($v.matched_files). Tested: \($v.tested).",
    if .mutants_killed + .mutants_lived == 0 then "No mutation received a test verdict." else empty end,
    (.diff.files[]? | select(.walked == false) | "Outside scan: \(.file_name)")
  ' "$report"
  return "$rc"
}

review_packages() {
  local name=$1 dir
  local -a targets=() packages=()
  shift
  for dir in "$@"; do
    dir=${dir%/}
    targets+=("./${dir#./}")
    packages+=("./${dir#./}/...")
  done
  if [[ ! -s $reports/diff.json ]]; then
    baseline "${packages[@]}"
  fi
  unleash "$name" "${targets[@]}"
}

case "$1" in
  package)
    review_packages "$@"
    ;;
  one)
    file=${2%%:*}
    target="./${file%/*}"
    case "$3" in
      local)
        baseline "$target"
        unleash replay --timeout-min 90s --mutant "$2" "$target"
        ;;
      cross)
        baseline ./...
        unleash replay --cross-package --test-selection=false --schemata=false --timeout-min 90s --mutant "$2" "$target"
        ;;
      *) exit 2 ;;
    esac
    ;;
  diff)
    base=$(git merge-base HEAD "$2")
    git diff --numstat --no-renames -z "$base" -- internal/platform >"$GOCOVERDIR/paths"
    git ls-files --others --exclude-standard -z -- internal/platform |
      while IFS= read -r -d '' file; do printf '1\t0\t%s\0' "$file"; done >>"$GOCOVERDIR/paths"
    touch "$GOCOVERDIR/source" "$GOCOVERDIR/tests"
    while IFS=$'\t' read -r -d '' added _ file; do
      dir=${file%/*}
      case "$file" in
        *test/* | *.pb.go | *.gen.go) continue ;;
        *_test.go) echo "$dir" >>"$GOCOVERDIR/tests" ;;
        *.go)
          if [[ $added != 0 ]]; then
            echo "${file#internal/platform/}" >>"$GOCOVERDIR/source"
          else
            echo "No added lines: $file"
          fi
          ;;
      esac
    done <"$GOCOVERDIR/paths"
    sed 's|/[^/]*$||;s|^|internal/platform/|' "$GOCOVERDIR/source" | sort -u >"$GOCOVERDIR/dirs"
    sort -u "$GOCOVERDIR/tests" | comm -23 - "$GOCOVERDIR/dirs" >"$GOCOVERDIR/test-only"
    targets=()
    while IFS= read -r dir; do
      if [[ -d $dir ]]; then
        targets+=("./$dir")
      fi
    done <"$GOCOVERDIR/test-only"
    if [[ ! -s $GOCOVERDIR/source && ${#targets[@]} == 0 ]]; then
      echo "No platform production or test targets in this diff."
      exit 0
    fi
    if [[ -s $GOCOVERDIR/source ]]; then
      baseline ./internal/platform/...
      unleash diff --diff "$base" ./internal/platform
      jq -e --rawfile expected "$GOCOVERDIR/source" '
        ($expected | split("\n") - [""]) - [.diff.files[] | select(.walked) | .file_name] |
        if length == 0 then true else error("Changed files outside scan: \(.)") end
      ' "$reports/diff.json" >/dev/null
    fi
    if ((${#targets[@]})); then
      review_packages test-only "${targets[@]}"
    fi
    ;;
  *) exit 2 ;;
esac
