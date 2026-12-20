#!/usr/bin/env bash
set -euo pipefail

export GOWORK=off GOTOOLCHAIN=local GOENV=off GOFLAGS=''
root=$PWD
if [[ $1 == release ]]; then
  paths=$(python3 -IB dev/verify.py tool-path)
  export PATH="$root/.tools/bin:$paths:$PATH"
fi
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

has_go_tool() {
  local bin=$1 mod=$2 ver=$3
  [[ -x $bin ]] || return 1
  go version -m "$bin" 2>/dev/null | awk -v gv="go$go_version" -v m="$mod" -v v="$ver" '
    NR == 1 { ok_go = ($2 == gv) }
    $1 == "mod" && $2 == m && $3 == v { ok_mod = 1 }
    END { exit !(ok_go && ok_mod) }
  '
}

install_messaging_tools() {
  go install github.com/nats-io/nats-server/v2@v2.15.4
  go install github.com/nats-io/natscli/nats@v0.5.2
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
  install|audit)
    [[ $# == 1 || ( $1 == install && $# == 2 && $2 == --api ) ]] || { echo 'Use install [--api] or audit' >&2; exit 2; }
    mkdir -p .tools/bin
    stage=$(mktemp -d "$root/.tools/install.XXXXXXXX")
    trap 'rm -r -- "$stage"' EXIT
    export GOBIN="$stage/bin"
    inputs=$(cksum dev/tools/go.mod dev/tools/go.sum)
    if [[ $1 == install ]]; then
      tools=(github.com/zeromicro/go-zero/tools/goctl)
      if [[ $# == 1 ]]; then
        tools+=(google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc)
      fi
      go -C dev/tools install -mod=readonly "${tools[@]}"
      PATH="$GOBIN:$PATH" go run ./dev/generator verify-tools "${@:2}"
    else
      go -C dev/tools install -mod=readonly golang.org/x/vuln/cmd/govulncheck
      PATH="$GOBIN:$PATH" go run ./dev/generator verify-tools govulncheck
      go install github.com/google/go-licenses/v2@v2.0.1
      CGO_ENABLED=0 go install -tags 'containers_image_openpgp exclude_graphdriver_btrfs exclude_graphdriver_devicemapper' go.podman.io/skopeo/cmd/skopeo@v1.25.2
    fi
    go -C dev/tools mod verify
    [[ $(cksum dev/tools/go.mod dev/tools/go.sum) == "$inputs" ]] || { echo 'Tool manifests changed during installation' >&2; exit 1; }
    mv "$GOBIN"/* .tools/bin/
    ;;
  messaging)
    export GOBIN="$root/.tools/bin"
    mkdir -p "$GOBIN"
    if has_go_tool "$GOBIN/nats-server" github.com/nats-io/nats-server/v2 v2.15.4 &&
       has_go_tool "$GOBIN/nats" github.com/nats-io/natscli v0.5.2; then
      exit 0
    fi
    install_messaging_tools
    ;;
  messaging-linux)
    [[ $2 == amd64 || $2 == arm64 ]] || { echo 'Expected amd64 or arm64' >&2; exit 2; }
    dest="$root/.tools/bin/linux-$2"
    mkdir -p "$dest"
    stage=$(mktemp -d "$root/.tools/nats.XXXXXXXX")
    trap 'rm -r -- "$stage"' EXIT
    GOMODCACHE=$(go env GOMODCACHE)
    export GOMODCACHE GOPATH="$stage" GOBIN='' GOOS=linux GOARCH="$2" CGO_ENABLED=0
    install_messaging_tools
    bin="$stage/bin"
    if [[ -d "$bin/linux_$2" ]]; then bin="$bin/linux_$2"; fi
    mv "$bin/nats" "$bin/nats-server" "$dest/"
    ;;
  core|image|release)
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
  *) echo 'Use install, messaging, messaging-linux, audit, core, image or release' >&2; exit 2 ;;
esac
