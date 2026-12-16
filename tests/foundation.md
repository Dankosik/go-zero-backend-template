# Local foundation verification

## Reproduce

From a clean Git checkout, install Go 1.27.5. Run the first group before installing any generator. First use of the Go module cache needs download access.

```sh
go build ./...
go test -count=1 ./...
```

With [mise and Just](../docs/development/README.md#set-up-the-tools) active, run the second group from the root. Start clean so a change in generated files is visible.

```sh
just tools
just verify-tools
just generate
git diff --exit-code
just generate
git diff --exit-code
git status --short
just foundation
go vet -tags foundation ./...
GOFLAGS=-race go test -count=1 -tags foundation ./tests/contract
PATH="$PWD/.tools/bin:$PATH" go test -race -count=1 -tags foundation ./tests/adoption
```

`just check` compares generation in private staging, checks import boundaries, lints Protobuf when present, checks formatting, validates the Go graph and runs vet, uncached tests and a build. `just foundation` also runs race tests and the two tagged suites in the template. The extra GOFLAGS invocation instruments the actual server subprocesses. The adoption command needs the repository's pinned generator binaries on PATH. It reads committed HEAD, so commit intended distribution inputs first.

## Evidence from 16 December 2026

Local macOS arm64 with cgo. The public commits `c0ca061` and `0c3d05b` have the same file trees as the tested base and code candidate respectively. Publication changed commit email metadata. The two independent reviews raised early upload rejection and a generated Go name mismatch. Both fixes passed the focused regressions and subsequent reviews. No hosted runs are implied.

| Boundary | Evidence and result |
| --- | --- |
| Clean checkout | A local clone built all commands from committed sources before tool installation. 43 ordinary test and subtest passes, no skipped test cases. Packages without tests are reported separately by Go. Two regenerations produced no diff. `just foundation` and tagged vet passed. |
| REST and RPC | [Subprocess tests](contract) passed, including 29 named tests and subtests under a race build. They use independent loopback ports and real processes. Missing, null, duplicate, malformed and oversized JSON, missing peer configuration, invalid listeners, peer mismatch, RPC size limits, timeout, saturation, cancellation, recovery and SIGTERM drain are checked. A controlled gRPC peer observes one business call, the deadline and cancellation. |
| Privacy and diagnostics | Synthetic authorization, cookie, idempotency, body and RPC markers tested in responses and process logs. The caller's trace is replaced. Both processes log the fresh trace with distinct spans. [Mounted tests](../internal/platform/web) cover redacted panic and route failures, no-read 401/403 with withheld fixed and chunked bodies, challenge preservation, a complete 408 on a slow upload and admission held through cancellation. These use test denials, without an identity provider. |
| Product adoption | [TestAdopt](adoption/adoption_test.go) passed outside the repository. An independent module built a numeric-name RPC, mixed and standalone APIs and worker. Missing bindings were reproduced, a conflicting existing destination and an edited generated route were both refused without tree changes, and HTTP and RPC additions preserved an edited negative-input rule. The mixed calculation failed when the peer stopped. The independent API continued serving. |
| Dependency checks | `go mod tidy -diff`, `go mod verify`, `go vet`, gopls diagnostics, Just formatting and ShellCheck on the rendered recipes passed. govulncheck 1.11.0 reported no vulnerabilities for the source or the three installed generator binaries after pinning. OSV-Scanner 2.7.1 found no issues in the source scan and Gitleaks found no leaks in the checkout scan. These are point-in-time results. |
| Test sensitivity | Gremlins 0.6.0 with one worker against the base diff killed 180 exercised mutations. Another 222 were outside its ordinary-test coverage, including CLI rendering, generated code and subprocess paths. No surviving exercised mutations or timeouts. This is 44.78% mutant coverage. The separate process and adoption results are behavioral evidence, not mutation coverage. |

An additional manual run with the file tree at `a0ef35a` returned 10 for 5 on the standalone API. A priority quote for 12,345 cents returned 250 basis points and a 308-cent fee. Duplicate keys produced 400. Paid calls produced 503 during outage and returned the same fee after restart. Readiness recovered in about one second in this run. SIGINT exited cleanly in about one second per process, including the generated worker after a tick. The [Triple walkthrough](../docs/development/README.md#add-an-http-operation) returned 15 for 5 and 400 for duplicate input. The added unary schema passed Buf FILE comparison against its prior image.

## Limits

This run does not qualify Linux, production capacity, identity, TLS, durable delivery, monitoring export, image builds, hosted CI or deployment. There is no supported historical release pair yet. The local schema comparison does not establish mixed-version compatibility. OpenAPI conversion and comparison remain future work. Review [recovery and trust limits](../docs/decisions/foundation.md) before extending the profiles.
