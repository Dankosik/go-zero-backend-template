# check=error=true
FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS builder
WORKDIR /src
ENV GOENV=off GOFLAGS="" GOWORK=off GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN test "$(go env GOVERSION)" = "go$(awk '$1 == "go" {print $2}' go.mod)" \
    && sha256sum go.mod go.sum > /tmp/modules.sha256 \
    && go mod download \
    && go mod verify \
    && sha256sum -c /tmp/modules.sha256

COPY . .
ARG TARGETOS
ARG TARGETARCH
ARG SERVICE
ARG COMMAND
RUN --network=none --mount=type=cache,target=/root/.cache/go-build,sharing=locked \
    GOPROXY=off CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" \
    go build -mod=readonly -pgo=off -trimpath -buildvcs=false -o /out/app "./services/$SERVICE/cmd/$COMMAND" \
    && sha256sum -c /tmp/modules.sha256

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ARG SOURCE
ARG REVISION
LABEL org.opencontainers.image.source="$SOURCE" org.opencontainers.image.revision="$REVISION"
LABEL org.opencontainers.image.description="Local service"
COPY --from=builder --chown=0:0 --chmod=0555 /out/app /app
USER 65532:65532
ENTRYPOINT ["/app"]
CMD ["-f", "/config/service.yaml"]
