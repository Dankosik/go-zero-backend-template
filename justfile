set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]

import? 'dev/template.just'
import? 'dev/postgres.just'
import? 'dev/messaging.just'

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

# Create a service with optional peer and installed messaging components.
add-service NAME KIND *options:
    go run ./dev/generator add-service "$@"

# Attach a ticker or select --jobs, --outbox or --inbox.
add-worker NAME COMMAND *options:
    go run ./dev/generator add-worker "$@"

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
    @for module in api/proto api/events; do \
        if [[ -d "$module" ]]; then \
            files="$(find "$module" -name '*.proto' -print)"; \
            if [[ -n "$files" ]]; then buf lint "$module"; fi; \
        fi; \
    done

static-inputs: verify-tools schema
    @files="$(gofmt -l .)"; if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go run ./dev/generator check

static: static-inputs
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
    bash dev/smoke.sh smoke "$1"

up TARGET="":
    bash dev/smoke.sh up "$1"

probe TARGET="":
    bash dev/smoke.sh probe "$1"

down TARGET="":
    bash dev/smoke.sh down "$1"

verify-images:
    bash dev/ci.sh images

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
    @paths=$(mise bin-paths | paste -sd: -); PATH="$paths:$PATH" python3 -IB dev/evidence.py verify "$1"
