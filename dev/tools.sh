#!/usr/bin/env bash
set -euo pipefail

GOBIN="${TOOLS_BIN:-$PWD/.tools/bin}"
mkdir -p "$GOBIN"
GOBIN=$(cd "$GOBIN" && pwd -P)
export GOBIN
go_version=$(go env GOVERSION)
mod_version=$(awk '$1 == "go" {print $2}' go.mod)
[[ "$go_version" == "go$mod_version" ]] || {
  echo "Use Go from go.mod" >&2
  exit 1
}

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
    ;;
  *)
    echo "Usage: $0 [all|check]" >&2
    exit 2
    ;;
esac
