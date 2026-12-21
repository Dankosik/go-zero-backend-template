# Local foundation verification

## Reproduce

Use Go 1.27.5 from the repository root. The committed bindings are sufficient for these checks. They use local processes and loopback ports. First use of the Go module cache needs download access.

```sh
go test -count=1 ./services/standalone/internal/handler
go test -race -count=1 ./internal/platform/web ./tests/adoption/invitations/...
go test -count=1 -tags foundation ./tests/contract
GOFLAGS=-race go test -count=1 -tags foundation ./tests/contract
```

The last command instruments the test and the binaries it builds. With [mise and Just](../docs/development/README.md#set-up-the-tools) active, run `just foundation` for the repository checks, including validation of the [required process cases](../dev/policy/contract-tests.txt).

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [Standalone handler](../services/standalone/internal/handler/operation_test.go) | Send 5 to `POST /v1/double` and expect 10. Change the multiplier to 3 in a [disposable copy](../docs/development/README.md#use-a-pattern-in-a-product). The same assertion must fail on 15. |
| [HTTP deadlines and responses](../internal/platform/web/server_test.go) | Delay the headers, then send the body separately while access checks run. A complete upload reaches the operation once. Withhold the final byte and check for 408 with zero operations. Reset the socket during a large reply and inspect the single completion and recorded span. |
| [Invitations](adoption/invitations/internal/handler/operation_test.go) | Exercise generated Auth registration, creation, retrieval, denial before decoding, replay and revocation. Verify response fields and counts of business calls and effects separately. The test model covers the [HTTP contract](../api/invitations.md). A product must verify its issuer, permissions, transaction and concurrent recovery independently. |
| [Quotes and Rates](contract/foundation_test.go) | Start Quotes before Rates. Quotes stays live, returns 503 for readiness and fails a paid request within a second. A free quote succeeds. Standalone stays ready and returns 10. Start Rates, stop it and restore it at the same address. Paid requests recover twice on the original Quotes process. |
| [Controlled RPC](contract/peer_test.go) | Hold a paid request at Rates. Verify the deadline, overload rejection and cancellation of the RPC when the caller disconnects. In a separate request, send SIGTERM to Quotes, wait until the listener closes and release the reply. The original caller gets the full quote and the process must exit cleanly. |

[Data checks](data.md) cover loss of required database access alongside a stateless neighbor. [Orders replay](e2e/README.md) exercises the separate case where saved responses remain available during peer loss. Those checks use disposable infrastructure.

## Verify a browser integration

Use the [independent copy](../docs/development/README.md#take-the-protected-operation) with a test-only identity. Serve a page and both API paths on one loopback origin. Check that JavaScript reads 201 and the relative `Location`, then gets 200 with the same ID and email. Omit the token and parse the 401 problem and Bearer challenge.

Hold the first 201 before it reaches the page. Cancel the fetch, resubmit the same input and key and compare both creation results and the number of records. For a separate action hide `Location` from the script and confirm that it opens the ID path with one GET and no extra POST. This checks client recovery against a model. Only a separate-origin deployment requires the [CORS checks](../api/invitations.md#browser-placement).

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
