# Local foundation verification

## Reproduce

Use Go 1.27.5 from the repository root. The committed bindings are sufficient for these checks. They use local processes and loopback ports. First use of the Go module cache needs download access.

```sh
go test -count=1 ./services/standalone/internal/handler
go test -count=1 -tags foundation ./tests/contract
GOFLAGS=-race go test -count=1 -tags foundation ./tests/contract
```

The last command instruments the test and the binaries it builds. With [mise and Just](../docs/development/README.md#set-up-the-tools) active, run `just foundation` for the repository checks, including validation of the [required process cases](../dev/policy/contract-tests.txt).

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [Standalone handler](../services/standalone/internal/handler/operation_test.go) | Send 5 to `POST /v1/double` and expect 10. Change the multiplier to 3 in a [disposable copy](../docs/development/README.md#use-a-pattern-in-a-product). The same assertion must fail on 15. |
| [Quotes and Rates](contract/foundation_test.go) | Start Quotes before Rates. Quotes stays live, returns 503 for readiness and fails a paid request within a second. A free quote succeeds. Standalone stays ready and returns 10. Start Rates, stop it and restore it at the same address. Paid requests recover twice on the original Quotes process. |
| [Controlled RPC](contract/peer_test.go) | Hold a paid request at Rates. Verify the deadline, overload rejection and cancellation of the RPC when the caller disconnects. In a separate request, send SIGTERM to Quotes, wait until the listener closes and release the reply. The original caller gets the full quote and the process must exit cleanly. |

[Data checks](data.md) cover loss of required database access alongside a stateless neighbor. [Orders replay](e2e/README.md) exercises the separate case where saved responses remain available during peer loss. Those checks use disposable infrastructure.

## Protected runtime

[Decisions](../docs/decisions/foundation.md#protected-transports) · [Operator inputs](../docs/operations/README.md#protected-service-runtime) · [Independent adoption](../docs/development/README.md#use-a-pattern-in-a-product)

Use the [locked tools](../docs/development/README.md#set-up-the-tools), the Go environment from the justfile and local Docker. Run `just verify-change BASE_SHA` on a clean commit. The following focused checks exercise the protected executable and the existing durable examples. Set up the broker tools before the Orders cases.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local
go test -count=1 -tags foundation ./tests/contract
go test -count=1 -race -tags messaging -p=1 -v -run '^Test(ProtectedNotes|ProtectedImage|StartupReleasesSession)$' \
  ./tests/adoption/testdata/notes/cmd/protected ./tests/e2e ./tests/integration
go test -count=1 -tags messaging -run '^Test(OrdersShutdown|MessagingReadiness|MessagingDraftDelivery|RecoveryCommands)$' ./tests/e2e
```

### Local evidence from 21 December 2026

Go 1.27.5 on macOS arm64, Docker Engine 29.8.2 through OrbStack. The planning base was `63926c8`. The branch incorporated the instructions-only change in `6344dba`. Results below refer to local commits before documentation edits. Between `942072fe` and `71ae1122` only the protected fixture's failure reasons and their process tests changed.

| Scope | Command and observations |
| --- | --- |
| Settings and process isolation | [Configuration cases](../internal/platform/local/config_test.go) and [process refusals](contract/process_test.go) include unknown and nested duplicate fields, alternate formats, invalid budgets and a blocked FIFO. With an empty environment the default Standalone YAML served 10 for 5 and exited cleanly on TERM. |
| HTTP and RPC | [Protected routes](contract/protected_test.go) check denial before handler entry, a later route, unavailable verification and TERM across listener startup. [Protected unary RPC](contract/peer_tls_test.go) checks both identities, missing credentials, TLS version, plaintext refusal, typed calls and reconnection on the original client. |
| Protected executable | The three focused race cases above passed on `71ae1122`. The harness and in-process cleanup check used race instrumentation. The child executable and image used ordinary builds. [IPv6 process test](e2e/protected_test.go) used a five-second operation and seven-second wait. It refused bad trust, wrong role, authority and grants, an incompatible projection and a busy port. A stopped startup released the pool. Replacing expired verification and restoring lookup permissions recovered reads on the same process. A held read survived listener closure. |
| Data and cache | `python3 -IB dev/verify.py test data` with a fresh `REPO_SCRATCH` passed 51 named cases on `942072fe`. [Data](data.md) includes PostgreSQL restart on the same application processes, both login roles over verified DNS, Valkey outage, interrupted writes and recovery on replacement. An earlier run failed when PostgreSQL did not come back during cache rotation. A diagnostic retry and the complete unmodified rerun passed. The first failure's cause remains unconfirmed. |
| S01 | Repeated the guide at `942072fe` in `example.org/measure` with checkout and source archive reads denied, existing Go caches, workspace discovery off and no replacement. Only staged goctl generation used its own explicit workspace. Regenerating routes and types preserved 26 files. The wrong multiplier produced 15 instead of 10. After the edit, −100 returned −200 and −101 changed from −202 to 400. Both INT and TERM gave 503 for readiness and new work on keep-alive, live 200, then exit 0. |
| Dependency control | The initial independent module selected `x/net` v0.58.0 and reported six govulncheck findings. The guide now selects the starter's v0.65.0. In a new copy, `go mod tidy -diff`, `go mod verify`, `go vet ./...`, build, 39 race cases and `govulncheck ./...` passed. The binary linked gRPC v1.84.0 and ran without a peer, store or credential. |
| S12 | `just verify-images standalone/standalone` on `942072fe` selected only Standalone. Changing its binary hash or assigning the smoke result an application database role in separate copies failed the evidence reader. `just verify-images` on `71ae1122` passed scans, runtime behavior and evidence for Quotes, Rates and Standalone on Linux amd64. Both runs reported the same Standalone binary SHA-256 `d896891c8ae82096f948b801e50433792e663231ea6609da37dc2b4cd0adbc56`. Retain each run's own index, manifests and reports. |

**Protected image scope.** [TestProtectedImage](integration/protected_test.go) built `tests/adoption/testdata/notes/cmd/protected` for Linux arm64. A host client verified the HTTPS certificate and stored title through the loopback-published port. Invalid credentials returned 401, plaintext returned 400 and a wrong server name failed TLS. The application session used TLS and the API login. Marked data and addresses stayed out of process diagnostics, including native handshake errors. The nonroot container exited 0 on TERM with an idle TLS connection. Its configuration and SHA-256 identities at `71ae1122` were as follows.

| Artifact | SHA-256 |
| --- | --- |
| Protected binary | `c3e5af454e76c1b74851877237c9dbefe4df1e42922d7c78b7bb414de7e750b7` |
| Local Docker image ID | `a6bd6b2705009103d3c899d648a5740c7a51c5edec98a1a1016c57f13d5afc3f` |
| Inline service YAML in the image test | `1c083d03e8c455bf66a2f06c6f604e77ccfaa818ed85c60feeed8b2ab7de921e` |

The fixture has a local smoke result only. It has no S12 release index, distribution package or deployment approval. The default services remain anonymous. Native Linux host behavior, production DNS, certificate authority and identity provider, RPC bind redaction, sustained capacity and the [Invitations rollout](../docs/roadmap.md#p1-create-a-protected-resource) remain open.

## Evidence from 16 December 2026

Local macOS arm64 with cgo. The public commits `c0ca061` and `0c3d05b` have the same file trees as the tested base and code candidate respectively. Publication changed commit email metadata. The two independent reviews raised early upload rejection and a generated Go name mismatch. Both fixes passed the focused regressions and subsequent reviews. No hosted runs are implied.

| Boundary | Evidence and result |
| --- | --- |
| Clean checkout | A local clone built all commands from committed sources before tool installation. 43 ordinary test and subtest passes, no skipped test cases. Packages without tests are reported separately by Go. Two regenerations produced no diff. `just foundation` and tagged vet passed. |
| REST and RPC | [Subprocess tests](contract) passed, including 29 named tests and subtests under a race build. They use independent loopback ports and real processes. Missing, null, duplicate, malformed and oversized JSON, missing peer configuration, invalid listeners, peer mismatch, RPC size limits, timeout, saturation, cancellation, recovery and SIGTERM drain are checked. A controlled gRPC peer observes one business call, the deadline and cancellation. |
| Privacy and diagnostics | Synthetic authorization, cookie, idempotency, body and RPC markers tested in responses and process logs. The caller's trace is replaced. Both processes log the fresh trace with distinct spans. [Mounted tests](../internal/platform/web) cover redacted panic and route failures, no-read 401/403 with withheld fixed and chunked bodies, challenge preservation, a complete 408 on a slow upload and admission held through cancellation. These use test denials, without an identity provider. |
| Product adoption | The former `TestAdopt` passed outside the repository. An independent module built a numeric-name RPC, mixed and standalone APIs and worker. Missing bindings were reproduced, a conflicting existing destination and an edited generated route were both refused without tree changes, and HTTP and RPC additions preserved an edited negative-input rule. The mixed calculation failed when the peer stopped. The independent API continued serving. |
| Dependency checks | `go mod tidy -diff`, `go mod verify`, `go vet`, gopls diagnostics, Just formatting and ShellCheck on the rendered recipes passed. govulncheck 1.11.0 reported no vulnerabilities for the source or the three installed generator binaries after pinning. OSV-Scanner 2.7.1 found no issues in the source scan and Gitleaks found no leaks in the checkout scan. These are point-in-time results. |
| Test sensitivity | Gremlins 0.6.0 with one worker against the base diff killed 180 exercised mutations. Another 222 were outside its ordinary-test coverage, including CLI rendering, generated code and subprocess paths. No surviving exercised mutations or timeouts. This is 44.78% mutant coverage. The separate process and adoption results are behavioral evidence, not mutation coverage. |

An additional manual run with the file tree at `a0ef35a` returned 10 for 5 on the standalone API. A priority quote for 12,345 cents returned 250 basis points and a 308-cent fee. Duplicate keys produced 400. Paid calls produced 503 during outage and returned the same fee after restart. Readiness recovered in about one second in this run. SIGINT exited cleanly in about one second per process, including the generated worker after a tick. The Triple walkthrough returned 15 for 5 and 400 for duplicate input. The added unary schema passed Buf FILE comparison against its prior image.

## Limits

This run does not qualify Linux, production capacity, identity, TLS, durable delivery, monitoring export, image builds, hosted CI or deployment. There is no supported historical release pair yet. The local schema comparison does not establish mixed-version compatibility. OpenAPI conversion and comparison remain future work. Review [recovery and trust limits](../docs/decisions/foundation.md) before extending the profiles.
