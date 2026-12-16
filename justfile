set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]

export GOBIN := justfile_directory() / ".tools/bin"
export PATH := GOBIN + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"
export GOENV := "off"
export GOFLAGS := ""

# Install the pinned generators, independently of the serving graph.
tools:
    bash dev/tools.sh install

# Install additional Go tools for security and registry verification.
audit-tools:
    bash dev/tools.sh audit

verify-tools:
    @test "{{ just_version() }}" = "1.59.0" || { echo "expected just 1.59.0, found {{ just_version() }}" >&2; exit 1; }
    go run ./dev/generator verify-tools

doctor PROFILE="core":
    bash dev/tools.sh "$1"

new-project MODULE DEST:
    go run ./dev/generator new-project "$@"

# Add an api, rpc or worker service with optional --rpc-client=NAME.
add-service NAME KIND *options:
    go run ./dev/generator add-service "$@"

generate:
    go run ./dev/generator generate

fmt:
    gofmt -w .

list-targets FORMAT="":
    @go run ./dev/repo list ${1:+"$1"}

build TARGET="":
    go run ./dev/repo build ${1:+"$1"}

run TARGET:
    go run ./dev/repo run "$1"

[arg("SERVICE", pattern="[a-z][a-z0-9]{0,30}|")]
test SERVICE="":
    if [[ -n "$1" ]]; then go test -count=1 "./services/$1/..."; else go test -count=1 ./...; fi

schema:
    @if [[ -d api/proto ]]; then \
        files="$(find api/proto -name '*.proto' -print)"; \
        if [[ -n "$files" ]]; then buf lint; fi; \
    fi

static: verify-tools schema
    @files="$(gofmt -l .)"; if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go run ./dev/generator check
    go vet ./...

check: static test build

foundation: check
    go test -race -count=1 ./...
    if [[ $(cat dev/policy/mode) == template ]]; then go test -tags foundation -count=1 ./tests/contract ./tests/adoption; else test -f .foundation.json; fi

contracts BASE:
    bash dev/ci.sh contracts "$1"

verify-source BASE:
    bash dev/ci.sh source "$1"

security:
    bash dev/ci.sh security

image TARGET:
    bash dev/images.sh image "$1"

images:
    bash dev/images.sh image

# Build and exercise an isolated process group without publishing any ports.
smoke TARGET="":
    @t="$1"; if [[ -z "$t" ]]; then t=$(python3 dev/verify.py single); fi; bash dev/images.sh image "$t"; bash dev/smoke.sh smoke "$t"

up TARGET="":
    @t="$1"; if [[ -z "$t" ]]; then t=$(python3 dev/verify.py single); fi; bash dev/images.sh image "$t"; bash dev/smoke.sh up "$t"

probe TARGET="":
    @t="$1"; if [[ -z "$t" ]]; then t=$(python3 dev/verify.py single); fi; bash dev/smoke.sh probe "$t"

down TARGET="":
    @t="$1"; if [[ -z "$t" ]]; then t=$(python3 dev/verify.py single); fi; bash dev/smoke.sh down "$t"

verify-images:
    bash dev/ci.sh images

verify-product:
    bash dev/ci.sh product

# Select the PR checks for the current clean HEAD.
verify-change BASE:
    bash dev/ci.sh change "$1"

# Run the full gate against an explicit comparison commit.
pr BASE:
    bash dev/ci.sh pr "$1"

# First commit only. All other comparisons require a distinct base.
bootstrap:
    bash dev/ci.sh bootstrap

# Produce an offline test-only bundle, never a deployment.
candidate TARGET VERSION BASE:
    bash dev/ci.sh candidate "$3" "$1" "$2"

verify-evidence DIR:
    @paths=$(mise bin-paths | paste -sd: -); PATH="$paths:$PATH" bash dev/release.sh verify "$1"
