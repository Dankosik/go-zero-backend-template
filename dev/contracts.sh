#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off GOTOOLCHAIN=local GIT_NO_REPLACE_OBJECTS=1
exec python3 -IB dev/contracts.py "$@"
