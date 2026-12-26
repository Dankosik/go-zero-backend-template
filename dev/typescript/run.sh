#!/usr/bin/env bash
set -euo pipefail

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp dev/typescript/*.json "$stage/"
(cd "$stage" && npm ci --ignore-scripts --no-fund --no-audit)
generate="$stage/node_modules/.bin/openapi-typescript"

if [[ $# -eq 2 ]]; then
  "$generate" "$1" -o "$2"
  exit
fi

cp dev/typescript/*.ts "$stage/"
for service in invitations invitations/jobs payments; do
  spec="examples/$service/api/openapi.yaml"
  types="$stage/${service//\//-}.d.ts"
  "$generate" "$spec" -o "$types"
  "$generate" "$spec" -o "$types" --check
done
"$stage/node_modules/.bin/tsc" -p "$stage"
export TYPESCRIPT_DIR="$stage"
for service in invitations payments; do
  go run ./dev/checknoskip -- go test -race -count=1 -tags=integration,typescript \
    -run '^TestTypeScriptClient$' -timeout=3m "./examples/$service/integration"
done
