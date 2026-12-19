#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 2 ]; then
    echo "usage: bash dev/smoke.sh up|probe|down|smoke S[/C] or runtime|verify DIR" >&2
    exit 2
fi
export SMOKE_ACTION="$1" SMOKE_TARGET="$2"
work=$(mktemp -d "${TMPDIR:-/tmp}/smoke.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
events="$work/events"
if [[ $1 == up || $1 == smoke ]]; then
    export SMOKE_SNAPSHOT="$work/images"
    bash dev/images.sh image "$SMOKE_TARGET" "$SMOKE_SNAPSHOT"
fi
go test -tags smoke -count=1 -timeout 30m -json -run '^TestContainers$' ./dev/internal/probe |
    tee "$events" | jq --unbuffered -jr 'select(.Action == "output" or .Action == "build-output") | .Output'
jq -se '
    [.[] | select(.Test == "TestContainers") | .Action | select(. == "run" or . == "pass")] == ["run","pass"]
    and [.[] | select(.Test == null) | .Action | select(. == "start" or . == "pass")] == ["start","pass"]
    and all(.[]; .Action != "skip" and .Action != "fail" and .Action != "build-fail")
' "$events" >/dev/null || { echo "Missing or skipped TestContainers outcome" >&2; exit 1; }
