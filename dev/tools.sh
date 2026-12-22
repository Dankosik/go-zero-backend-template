#!/usr/bin/env bash
set -euo pipefail

GOBIN="${TOOLS_BIN:-$PWD/.tools/bin}"
mkdir -p "$GOBIN"
GOBIN=$(cd "$GOBIN" && pwd -P)
export GOBIN
[[ $(go env GOVERSION) == "go$(awk '$1 == "go" {print $2}' go.mod)" ]] || { echo "Use Go from go.mod" >&2; exit 1; }

profile="${1:-all}"
case "$profile" in
  check)
    go -C dev/tools install -mod=readonly \
      github.com/zeromicro/go-zero/tools/goctl \
      google.golang.org/protobuf/cmd/protoc-gen-go \
      google.golang.org/grpc/cmd/protoc-gen-go-grpc
    ;;
  all)
    go -C dev/tools install -mod=readonly tool
    if [[ ! -x "$GOBIN/nats-server" ]] || [[ "$("$GOBIN/nats-server" --version 2>/dev/null || true)" != "nats-server: v2.15.4" ]]; then
      go install github.com/nats-io/nats-server/v2@v2.15.4
    fi
    if [[ ! -x "$GOBIN/nats" ]] || [[ "$("$GOBIN/nats" --version 2>/dev/null || true)" != "v0.5.2" ]]; then
      go install github.com/nats-io/natscli/nats@v0.5.2
    fi
    ;;
  *)
    echo "Usage: $0 [all|check]" >&2
    exit 2
    ;;
esac

case "$(uname -sm)" in
  'Darwin arm64') target=darwin-arm64; digest=7bf59e81ba20e523cf31bfad4cb2664fec300456bf9014b35cba6d49e5d5c5aa ;;
  'Linux x86_64') target=linux-x64; digest=def514307e277cb4cd3a9de2c5c7b8eb1b600d02466afe45266b55737a2d6cc0 ;;
  'Linux aarch64') target=linux-arm64; digest=75deab7c0b2982f6806fdde1ba03d7505d06d5c906e34793d985177351d48b77 ;;
  *) echo "Unsupported Squawk platform" >&2; exit 1 ;;
esac
tool="$GOBIN/squawk"
if [[ ! -x $tool ]] || ! echo "$digest  $tool" | shasum -a 256 -c -; then
  temp=$(mktemp "$GOBIN/squawk.XXXXXXXX")
  trap 'rm -f "$temp"' EXIT
  curl -fsSL --proto '=https' --proto-redir '=https' --max-time 120 --retry 2 -o "$temp" \
    "https://github.com/sbdchd/squawk/releases/download/v2.75.0/squawk-$target"
  echo "$digest  $temp" | shasum -a 256 -c -
  chmod 755 "$temp"
  mv "$temp" "$tool"
fi
