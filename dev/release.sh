#!/usr/bin/env bash
set -euo pipefail

case "${1-}:$#" in
    rehearse:2|seal:4|verify:2) ;;
    *)
        echo 'usage: release.sh rehearse DIR | seal DIR SERVICE/COMMAND vX.Y.Z | verify DIR' >&2
        exit 2
        ;;
esac
exec python3 -I -B "$(dirname "$0")/evidence.py" "$@"
