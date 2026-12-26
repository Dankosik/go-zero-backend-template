set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]
tools_bin_env := env("TOOLS_BIN", "")
tools_bin := if tools_bin_env == "" { justfile_directory() / ".tools/bin" } else { absolute_path(tools_bin_env) }
export PATH := tools_bin + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"
export GOENV := "off"
export GOFLAGS := ""
export GORACE := env("GORACE", "atexit_sleep_ms=0")

tools:
    mkdir -p "{{ tools_bin }}"
    [[ "$(go env GOVERSION)" == "go$(awk '$1 == "go" {print $2}' go.mod)" ]] || { echo "Use Go from go.mod" >&2; exit 1; }
    GOBIN="{{ tools_bin }}" go -C dev/tools install -mod=readonly google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen

generate *surface:
    go run ./dev/generate generate {{ surface }}

generate-typescript spec output:
    bash dev/typescript/run.sh "$1" "$2"

check-typescript:
    bash dev/typescript/run.sh

fmt:
    golangci-lint fmt ./... ./examples/notes/integration/testdata/notes ./tests/fixtures/probe/testdata/images ./tests/integration/testdata/probe
    taplo fmt
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shfmt -w -i 2 -ci --

lint-docs:
    GITLEAKS_CONFIG_TOML=extend.useDefault=true gitleaks dir --redact --ignore-gitleaks-allow --gitleaks-ignore-path /dev/null .
    git ls-files --cached --others --exclude-standard -z '*.md' | xargs -0 lychee --offline --include-fragments --no-progress --
    rumdl check .
    typos

lint-static: lint-docs
    just --fmt --unstable --check
    editorconfig-checker -disable-indentation
    actionlint
    zizmor --offline --persona=pedantic .github/workflows
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shellcheck --enable=check-extra-masked-returns,check-set-e-suppressed,deprecate-which,require-double-brackets --
    git ls-files --cached --others --exclude-standard -z '*.sh' | xargs -0 shfmt -d -i 2 -ci --
    taplo check
    taplo fmt --check
    hadolint --failure-threshold style --disable-ignore-pragma build/Dockerfile
    promtool check rules deploy/observability/prometheus-rules.yaml
    promtool test rules deploy/observability/prometheus-rules-test.yaml
    go run ./dev/checkconfigs
    git ls-files --cached --others --exclude-standard -z -- '*.sql' ':!deploy/postgres.sql' | xargs -0 sqruff lint --
    buf lint
    buf format -d --exit-code
    go mod tidy -diff
    go mod verify
    go -C dev/tools mod tidy -diff
    go -C dev/tools mod verify

lint-go:
    golangci-lint config verify
    @diff=$(golangci-lint fmt --diff ./... ./examples/notes/integration/testdata/notes ./tests/fixtures/probe/testdata/images ./tests/integration/testdata/probe); if [[ -n "$diff" ]]; then printf 'Run just fmt to format\n%s\n' "$diff" >&2; exit 1; fi
    golangci-lint run --allow-parallel-runners --timeout=6m --build-tags=integration,keycloak,typescript ./... ./tests/fixtures/probe/testdata/images ./tests/integration/testdata/probe

lint: lint-static lint-go

boundaries:
    go run ./dev/checkboundaries

check-migrations:
    #!/usr/bin/env bash
    set -euo pipefail
    find examples tests/fixtures internal/platform -name '.*' -prune -o -type f -name '*.sql' -print0 | {
        in_tx=()
        no_tx=()
        while IFS= read -r -d '' f; do
            [[ $f =~ (^internal/platform/|/migrations/|/0[0-9]{4}_) ]] || continue
            if grep -F -- '-- +goose NO TRANSACTION' "$f" >/dev/null; then
                no_tx+=("$f")
            elif [[ $? == 1 ]]; then
                in_tx+=("$f")
            else
                exit 1
            fi
        done
        if (( ${#in_tx[@]} > 0 )); then squawk check --include=require-table-schema "${in_tx[@]}"; fi
        if (( ${#no_tx[@]} > 0 )); then squawk check --include=require-table-schema --no-assume-in-transaction "${no_tx[@]}"; fi
    }

check-gen: boundaries check-migrations
    go run ./dev/generate check

build-linux:
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...

test:
    GOFLAGS=-race go run ./dev/checknoskip -- go test -race -count=1 ./...

# Review changed platform lines and packages with test-only changes.
mutate-diff base="origin/main":
    bash dev/mutate.sh diff "$1"

# Exercise one or more package directories and their subpackages.
mutate-pkg +directories:
    bash dev/mutate.sh package "$@"

# Replay one report ID. Add 'cross' to include dependent packages.
mutate-one id scope="local":
    bash dev/mutate.sh one "$1" "$2"

# Inspect the entire platform without Docker.
mutate-platform:
    bash dev/mutate.sh package internal/platform

test-integration:
    go mod tidy -diff
    go run ./dev/checknoskip -- go test -race -count=1 -p=2 -parallel=1 -tags=integration -timeout=20m ./...

test-integration-shard shard:
    go mod download
    go mod tidy -diff
    go run ./dev/checknoskip --shard "$1" -- go test -race -count=1 -p=2 -tags=integration -timeout=15m

test-keycloak:
    go run ./dev/checknoskip -- go test -race -count=1 -tags=keycloak -timeout=5m ./tests/authentication/keycloak

audit:
    go tool -modfile=dev/tools/go.mod govulncheck -tags=integration,keycloak,typescript ./...
    go -C dev/tools list tool | xargs go -C dev/tools tool govulncheck
    osv-scanner scan source -r .

[parallel]
check: test lint _build

_build: check-gen build-linux
    go build ./...
