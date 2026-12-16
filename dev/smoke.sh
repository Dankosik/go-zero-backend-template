#!/usr/bin/env bash
set -eu
if [ "$#" -ne 2 ]; then
    echo "usage: bash dev/smoke.sh up|probe|down|smoke S[/C] or verify DIR" >&2
    exit 2
fi
export SMOKE_ACTION="$1" SMOKE_TARGET="$2"
exec go test -tags smoke -count=1 -timeout 0 -v -run '^TestContainers$' ./dev/internal/probe
