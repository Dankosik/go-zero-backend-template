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

tools profile="all":
    bash dev/tools.sh "$1"

generate surface="":
    python3 -IB dev/generate.py generate ${1:+"$1"}

fmt:
    gofmt -w .

lint-docs:
    GITLEAKS_CONFIG_TOML=extend.useDefault=true gitleaks dir --redact --ignore-gitleaks-allow --gitleaks-ignore-path /dev/null .
    git ls-files -z '*.md' | xargs -0 lychee --offline --include-fragments --no-progress --

lint-static: lint-docs
    just --fmt --unstable --check
    actionlint
    zizmor --offline .github/workflows
    shellcheck dev/*.sh
    buf lint
    @files=$(gofmt -l .); if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go -C dev/tools mod tidy -diff
    go -C dev/tools mod verify

lint-go:
    golangci-lint run --allow-parallel-runners --timeout=6m --build-tags=integration,keycloak ./...

lint: lint-static lint-go

boundaries:
    go run ./dev/check_boundaries.go

check-migrations:
    python3 -IB dev/check_migrations.py

check-gen: boundaries check-migrations
    python3 -IB dev/generate.py check
    python3 -IB -m unittest discover -s tests/compatibility

build-linux:
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...

test:
    GOFLAGS=-race python3 -IB dev/check_no_skip.py -- go test -race -count=1 ./...

test-integration:
    go mod tidy -diff
    python3 -IB dev/check_no_skip.py -- go test -race -count=1 -p=2 -parallel=2 -tags=integration -timeout=20m ./...

test-integration-shard shard:
    go mod download
    go mod tidy -diff
    python3 -IB dev/check_no_skip.py --shard "$1" -- go test -race -count=1 -p=2 -parallel=2 -tags=integration -timeout=15m

test-keycloak:
    python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=keycloak -timeout=5m ./tests/authentication/keycloak

audit:
    govulncheck ./...
    osv-scanner scan source -r .

[parallel]
check: test lint _build

_build: check-gen build-linux
    go build ./...
