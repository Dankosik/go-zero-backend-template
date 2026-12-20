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
expected=null
if [[ $1 == runtime || $1 == verify ]]; then
    expected=$(jq -ce '[.targets[].id | "TestContainers/" + .] | select(length > 0)' "$2/plan.json")
elif [[ $1 == smoke && -f $SMOKE_SNAPSHOT/plan.json ]]; then
    expected=$(jq -ce --arg id "$SMOKE_TARGET" '
        .targets as $targets |
        (if $id == "" then $targets[0].id elif ($id | contains("/")) then $id else $id + "/" + $id end) as $key |
        ($key | split("/")[0]) as $owner |
        [$targets[] | select(.id == $key or (.postgres and (.id | startswith($owner + "/")))) |
         "TestContainers/" + .id] | select(length > 0)
    ' "$SMOKE_SNAPSHOT/plan.json")
fi
go test -tags smoke -count=1 -timeout 30m -json -run '^TestContainers$' ./dev/internal/probe |
    tee "$events" | jq --unbuffered -jr 'select(.Action == "output" or .Action == "build-output") | .Output'
jq -se --argjson expected "$expected" --arg action "$1" '
    [.[] | select(.Test and (.Action == "run" or .Action == "pass"))] as $cases |
    [$cases[] | select(.Action == "run") | .Test] as $runs |
    $runs[0] == "TestContainers"
    and ($cases | group_by(.Test) | all(.[]; map(.Action) == ["run","pass"]))
    and (if $expected != null or $action == "smoke" then
              ($expected // [$runs[1] // ""]) as $targets |
              all($targets[]; test("^TestContainers/[^/]+/[^/]+$"))
              and ($runs[1:] | sort) == ([$targets[] | ., . + "/isolated"] | sort)
         elif $action == "down" then true
         else ($runs | length) > 1 end)
    and [.[] | select(.Test == null) | .Action | select(. == "start" or . == "pass")] == ["start","pass"]
    and all(.[]; .Action != "skip" and .Action != "fail" and .Action != "build-fail")
' "$events" >/dev/null || { echo "Missing, duplicate or skipped TestContainers outcome for $1" >&2; exit 1; }
