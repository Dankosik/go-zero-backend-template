#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 2 ]; then
    echo "usage: bash dev/smoke.sh up|probe|down|smoke S[/C] or verify DIR" >&2
    exit 2
fi
export SMOKE_ACTION="$1" SMOKE_TARGET="$2"
events=$(mktemp)
trap 'rm -- "$events"' EXIT
go test -tags smoke -count=1 -timeout 30m -json -run '^TestContainers$' ./dev/internal/probe |
    tee "$events" | jq --unbuffered -jr 'select(.Action == "output" or .Action == "build-output") | .Output'
jq -se '
    [.[] | select(.Test == "TestContainers") | .Action | select(. == "run" or . == "pass")] == ["run","pass"]
    and all(.[]; .Action != "skip" and .Action != "fail")
' "$events" >/dev/null || { echo "Missing or skipped TestContainers outcome" >&2; exit 1; }
