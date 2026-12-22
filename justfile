set default-list
set positional-arguments
set shell := ["bash", "-euo", "pipefail", "-c"]
export PATH := justfile_directory() / ".tools/bin" + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"
export GOENV := "off"
export GOFLAGS := ""

tools:
    bash dev/tools.sh

generate surface="":
    python3 -IB dev/generate.py generate ${1:+"$1"}

fmt:
    golangci-lint fmt

lint:
    just --fmt --unstable --check
    actionlint
    zizmor --offline --persona=pedantic .github/workflows
    git ls-files -z '*.sh' | xargs -0 shellcheck --
    ruff check dev tests
    hadolint build/Dockerfile
    GITLEAKS_CONFIG_TOML=extend.useDefault=true gitleaks dir --redact --ignore-gitleaks-allow --gitleaks-ignore-path /dev/null .
    git ls-files -z '*.md' | xargs -0 lychee --offline --include-fragments --no-progress --
    buf lint
    buf format -d --exit-code
    golangci-lint config verify
    @files=$(gofmt -s -l .); if [[ -n "$files" ]]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go -C dev/tools mod tidy -diff
    go -C dev/tools mod verify
    go vet -tags=integration,keycloak ./... ./tests/fixtures/probe/testdata/standalone ./tests/integration/testdata/probe
    golangci-lint run --timeout=6m --build-tags=integration,keycloak ./... ./tests/fixtures/probe/testdata/standalone ./tests/integration/testdata/probe

boundaries:
    go run ./dev/check_boundaries.go

check-migrations:
    python3 -IB dev/check_migrations.py

test:
    GOFLAGS=-race python3 -IB dev/check_no_skip.py -- go test -race -count=1 ./...

test-integration:
    go mod tidy -diff
    python3 -IB dev/check_no_skip.py -- go test -race -count=1 -p=2 -tags=integration -timeout=20m ./...

test-keycloak:
    python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=keycloak -timeout=5m ./tests/authentication/keycloak

audit:
    govulncheck -tags=integration,keycloak ./...
    go -C dev/tools list tool | xargs govulncheck -C dev/tools
    osv-scanner scan source -r .

[parallel]
check: test lint _build

_build: boundaries check-migrations
    python3 -IB dev/generate.py check
    python3 -IB -m unittest discover -s tests/compatibility
    go build ./...
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...
