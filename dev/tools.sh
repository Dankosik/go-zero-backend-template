#!/usr/bin/env bash
set -euo pipefail

export GOWORK=off GOTOOLCHAIN=local GOENV=off GOFLAGS=''
root=$PWD
go_version=$(awk '$1 == "go" {print $2}' go.mod)
[[ $(go env GOVERSION) == "go$go_version" ]] || { echo "Use Go $go_version" >&2; exit 1; }

plugin() {
  local name=$1 source=$2 checksum=$3 file
  file="$DOCKER_CONFIG/cli-plugins/docker-$name"
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --max-time 120 --retry 2 -o "$file.download" "https://github.com/docker/$source"
  printf '%s  %s\n' "$checksum" "$file.download" | sha256sum --check
  chmod 0755 "$file.download"
  mv "$file.download" "$file"
}

case "$1" in
  plugins)
    [[ $(uname -sm) == 'Linux x86_64' && ${DOCKER_CONFIG:-} == "${REPO_SCRATCH:?}/docker" ]] || exit 2
    mkdir -p "$DOCKER_CONFIG/cli-plugins"
    plugin buildx buildx/releases/download/v0.38.1/buildx-v0.38.1.linux-amd64 \
      e25d5cd675092bb5d1d03632fdc46cdf3fede7b514dc5f023a105e00d3ce5ad4
    plugin compose compose/releases/download/v5.8.1/docker-compose-linux-x86_64 \
      cf2713394ca63900da5d00e0be12045634cea93a504e1ab2f2ae24eed7f2d359
    docker buildx version
    docker compose version
    ;;
  install)
    [[ $# == 1 || ( $# == 2 && $2 == --api ) ]] || { echo 'Use install [--api]' >&2; exit 2; }
    mkdir -p .tools/bin
    stage=$(mktemp -d "$root/.tools/install.XXXXXXXX")
    trap 'rm -r -- "$stage"' EXIT
    export GOBIN="$stage/bin"
    cp dev/tools/goctl/go.mod.in "$stage/go.mod"
    cp dev/tools/goctl/go.sum.in "$stage/go.sum"
    go -C "$stage" mod download
    go -C "$stage" mod verify
    go -C "$stage" install -mod=readonly github.com/zeromicro/go-zero/tools/goctl
    cmp dev/tools/goctl/go.mod.in "$stage/go.mod"
    cmp dev/tools/goctl/go.sum.in "$stage/go.sum"
    tools=(goctl)
    if [[ $# == 1 ]]; then
      go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
      go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
      tools+=(protoc-gen-go protoc-gen-go-grpc)
    fi
    PATH="$GOBIN:$PATH" go run ./dev/generator verify-tools "${@:2}"
    for tool in "${tools[@]}"; do
      mv "$GOBIN/$tool" .tools/bin/
    done
    ;;
  audit)
    export GOBIN="$root/.tools/bin"
    mkdir -p "$GOBIN"
    go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
    go install github.com/google/go-licenses/v2@v2.0.1
    CGO_ENABLED=0 go install -tags 'containers_image_openpgp exclude_graphdriver_btrfs exclude_graphdriver_devicemapper' go.podman.io/skopeo/cmd/skopeo@v1.25.2
    ;;
  core|image|release)
    if [[ $1 == release ]]; then
      paths=$(mise bin-paths | paste -sd: -)
      export PATH="$PWD/.tools/bin:$paths:$PATH"
    fi
    go version
    git --version
    just --version
    go run ./dev/generator verify-tools
    if [[ $1 != core ]]; then
      docker version --format '{{.Server.Version}}'
      docker compose version
      docker buildx version
      jq --version
    fi
    if [[ $1 == release ]]; then
      python3 -IB dev/verify.py tools
    fi
    ;;
  *) echo 'Use install, audit, core, image or release' >&2; exit 2 ;;
esac
