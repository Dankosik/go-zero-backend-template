set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]

import 'dev/postgres.just'
import 'dev/messaging.just'

export GOBIN := justfile_directory() / ".tools/bin"
export PATH := GOBIN + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"
export GOENV := "off"
export GOFLAGS := ""

# Install all generators or use --api for goctl alone.
[arg("api", long="api", value="--api")]
[group("setup")]
tools api="":
    bash dev/tools.sh install ${1:+"$1"}

# Install the Go audit and image tools.
[group("setup")]
audit-tools:
    bash dev/tools.sh audit

_verify-just:
    @test "{{ just_version() }}" = "1.59.0" || { echo "expected just 1.59.0, found {{ just_version() }}" >&2; exit 1; }

# Verify the complete generator set, including RPC tools.
[group("setup")]
verify-tools: _verify-just
    python3 -IB dev/bindings.py verify-tools

# Diagnose the core or image setup.
[arg("PROFILE", pattern="core|image")]
[group("setup")]
doctor PROFILE="core":
    bash dev/tools.sh "$1"

# Regenerate contract bindings. Optionally select http, rpc or events.
[group("development")]
generate SURFACE="":
    python3 -IB dev/bindings.py generate ${1:+"$1"}

[group("development")]
fmt:
    gofmt -w .

[group("development")]
list-targets FORMAT="":
    @go run ./dev/repo list ${1:+"$1"}

[group("development")]
build TARGET="":
    go run ./dev/repo build ${1:+"$1"}

[group("development")]
run TARGET:
    go run ./dev/repo run "$1"

[arg("SERVICE", pattern="[a-z][a-z0-9]{0,30}|")]
[group("development")]
test SERVICE="":
    if [[ -n "$1" ]]; then go test -count=1 "./services/$1/..."; else go test -count=1 ./...; fi

[group("verification")]
schema:
    @for module in api/proto api/events tests/adoption/testdata/messaging/api/{proto,events} tests/adoption/invitations/testdata/events/api/events; do \
        if [[ -d "$module" ]]; then \
            files="$(find "$module" -name '*.proto' -print)"; \
            if [[ -n "$files" ]]; then buf lint "$module"; fi; \
        fi; \
    done

_check-generated: _verify-just
    python3 -IB dev/bindings.py check

[group("verification")]
static-inputs: _check-generated schema
    go run ./dev/repo boundaries
    @files="$(gofmt -l .)"; if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go -C dev/tools mod tidy -diff
    go -C dev/tools mod verify

[group("verification")]
static: static-inputs
    go vet ./...

# Check the project's generated files, sources, tests and builds.
[group("development")]
check: static test build

[group("verification")]
foundation: check
    @scratch=$(mktemp -d); trap 'rm -r -- "$scratch"' EXIT; \
        REPO_SCRATCH="$scratch" python3 -IB dev/verify.py test foundation

[group("verification")]
contracts BASE:
    bash dev/ci.sh contracts "$1"

[group("verification")]
verify-source BASE:
    bash dev/ci.sh source "$1"

[group("verification")]
security:
    bash dev/ci.sh security

[group("images")]
image TARGET:
    bash dev/images.sh image "$1"

[group("images")]
images:
    bash dev/images.sh image

# Build and exercise an isolated process group without publishing any ports.
[group("images")]
smoke TARGET="":
    bash dev/smoke.sh smoke "$1"

[group("images")]
up TARGET="":
    bash dev/smoke.sh up "$1"

[group("images")]
probe TARGET="":
    bash dev/smoke.sh probe "$1"

[group("images")]
down TARGET="":
    bash dev/smoke.sh down "$1"

[group("verification")]
verify-images TARGET="":
    bash dev/ci.sh images "" "$1"

# Run the fast composable PR checks locally against BASE (supports dirty working trees).
[group("verification")]
pr-fast BASE="origin/main":
    python3 -IB dev/pr_gate.py run --allow-dirty "$1"

# Select the PR checks for the current clean HEAD.
[group("verification")]
verify-change BASE:
    python3 -IB dev/pr_gate.py run "$1"

# Run the full gate against an explicit comparison commit.
[group("verification")]
pr BASE:
    bash dev/ci.sh pr "$1"

# First commit only. All other comparisons require a distinct base.
[group("verification")]
bootstrap:
    bash dev/ci.sh bootstrap
