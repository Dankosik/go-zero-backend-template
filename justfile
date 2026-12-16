set default-list
set positional-arguments
set shell := ["sh", "-eu", "-c"]

export GOBIN := justfile_directory() / ".tools/bin"
export PATH := GOBIN + ":" + env("PATH")
export GOTOOLCHAIN := "local"
export GOWORK := "off"

# Install code generators in .tools/bin.
tools:
    @build="$(mktemp -d)"; trap 'rm -r -- "$build"' EXIT; \
        go -C "$build" mod init tools.local/goctl-build; \
        go -C "$build" get github.com/zeromicro/go-zero/tools/goctl@v1.11.0 \
            golang.org/x/net@v0.65.0 \
            go.opentelemetry.io/otel@v1.48.0 \
            go.opentelemetry.io/otel/sdk@v1.48.0; \
        go -C "$build" install github.com/zeromicro/go-zero/tools/goctl
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2

verify-tools:
    @test "{{ just_version() }}" = "1.59.0" || { echo "expected just 1.59.0, found {{ just_version() }}" >&2; exit 1; }
    go run ./dev/generator verify-tools

new-project MODULE DEST:
    go run ./dev/generator new-project "$@"

# Add an api, rpc or worker service with optional --rpc-client=NAME.
add-service NAME KIND *options:
    go run ./dev/generator add-service "$@"

generate:
    go run ./dev/generator generate

fmt:
    gofmt -w .

build:
    go build ./...

[arg("NAME", pattern="[a-z][a-z0-9_-]*")]
run NAME:
    go run "./services/$1/cmd/$1"

test:
    go test -count=1 ./...

schema:
    @if [ -d api/proto ]; then \
        files="$(find api/proto -name '*.proto' -print)"; \
        if [ -n "$files" ]; then buf lint; fi; \
    fi

check: verify-tools schema && test build
    @files="$(gofmt -l .)"; if [ -n "$files" ]; then printf 'Run just fmt to format\n%s\n' "$files" >&2; exit 1; fi
    go mod tidy -diff
    go mod verify
    go run ./dev/generator check
    go vet ./...

foundation: check
    go test -race -count=1 ./...
    if [ -d tests/contract ]; then go test -tags foundation -count=1 ./tests/contract; fi
    if [ -d tests/adoption ]; then go test -tags foundation -count=1 ./tests/adoption; fi
