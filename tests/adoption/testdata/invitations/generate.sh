#!/usr/bin/env bash
set -euo pipefail

export PATH="$PWD/.tools/bin:$PATH"
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOFLAGS="" GOEXPERIMENT=""
python3 -IB dev/bindings.py verify-tools goctl

service=tests/adoption/testdata/invitations
stage=$(mktemp -d)
trap 'rm -r -- "$stage"' EXIT
cp go.mod "$service/invitations.api" "$stage/"
(
    cd "$stage"
    mkdir -p "$service"
    go work init .
    HOME="$PWD" TMPDIR="$PWD" GOWORK="$PWD/go.work" goctl api go --api invitations.api --dir "$service"
)
for file in handler/routes.go types/types.go; do
    mkdir -p "$service/internal/${file%/*}"
    cp "$stage/$service/internal/$file" "$service/internal/$file"
done
