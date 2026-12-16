#!/usr/bin/env bash
set -euo pipefail
umask 077
export GOWORK=off GOTOOLCHAIN=local GOENV=off GOFLAGS=''
exec python3 -IB dev/security.py "$@"
