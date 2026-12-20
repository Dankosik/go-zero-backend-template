#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 2 ]; then
    echo "usage: bash dev/smoke.sh up|probe|down|smoke S[/C] or runtime|verify DIR" >&2
    exit 2
fi
export SMOKE_ACTION="$1" SMOKE_TARGET="$2"
if [[ -z $SMOKE_TARGET && $1 != verify && $1 != runtime ]]; then
    SMOKE_TARGET=$(go run ./dev/repo list --json | jq -er '
        .targets | if length == 1 then .[0].id else error("Select a service or service/command") end')
fi
if [[ $1 == up || $1 == smoke ]]; then
    bash dev/images.sh image "$SMOKE_TARGET"
fi
events=$(mktemp)
trap 'rm -- "$events"' EXIT
go test -tags smoke -count=1 -timeout 30m -json -run '^TestContainers$' ./dev/internal/probe |
    tee "$events" | jq --unbuffered -jr 'select(.Action == "output" or .Action == "build-output") | .Output'
jq -se '
    [.[] | select(.Test == "TestContainers") | .Action | select(. == "run" or . == "pass")] == ["run","pass"]
    and (if env.SMOKE_ACTION | IN("verify","runtime","smoke") then
        any(.[]; .Action == "pass" and ((.Test // "") | endswith("/isolated")))
    else true end)
    and all(.[]; .Action != "skip" and .Action != "fail")
' "$events" >/dev/null || { echo "Missing or skipped TestContainers outcome" >&2; exit 1; }
