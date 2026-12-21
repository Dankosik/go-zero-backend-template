# Local foundation verification

## Reproduce

Use Go 1.27.5 from the repository root. The committed bindings are sufficient for these checks. They use local processes and loopback ports. First use of the Go module cache needs download access.

```sh
go test -count=1 ./services/standalone/internal/handler
go test -race -count=1 ./internal/platform/web ./tests/adoption/invitations/...
clients=./tests/adoption/testdata/messaging/clients/services/calculations/...
go test -count=1 -tags foundation ./tests/contract "$clients"
GOFLAGS=-race go test -count=1 -tags foundation ./tests/contract "$clients"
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
| [Protected HTTP](contract/protected_test.go) | Check authentication without a separate readiness probe, including rejection, unavailable trust and internal errors. Exercise unknown paths and unsupported methods with and without credentials, then exhaust the shared admission limit. Check the Bearer challenge, `Allow` only on 405, the route span on a denial and one completion per request. |

[Data checks](data.md) cover loss of required database access alongside a stateless neighbor. [Orders replay](e2e/README.md) exercises the separate case where saved responses remain available during peer loss. Those checks use disposable infrastructure.

## Named service clients

[P1.4 checklist](../docs/architecture/service-clients/tasks.md) · [Failure policy](../docs/architecture/service-clients/README.md) · [Independent source and image exercises](adoption/testdata/messaging/clients/README.md) · [Group recovery](../deploy/README.md#recovery)

The integration base was `2ec99fb` with P1.1 and P1.3. Local observations used Go 1.27.5 on macOS arm64 with Docker Engine 29.8.2. The template retains three commands. The separate product adds two commands only in the disposable checkout.

| Scope | Observation |
| --- | --- |
| C01 · Orders | The [server-side budget test](adoption/testdata/messaging/services/orders/internal/logic/draft_test.go) observed 400, 300 and 50 ms for 1,800, 1,200 and 950 ms left. At or below 900 ms and on cancellation it saw no dispatch. [Peer tests](../internal/platform/peer/client_test.go) checked 700 ms for a reserved stage, 120 ms for a child and 50 ms for an ordinary short call. The [mounted route](adoption/testdata/messaging/services/orders/internal/handler/draft_test.go) on `822a81c` returned 504 after 401 ms without durable effects, 503 while unavailable and 201 on recovery. A delayed concurrent loser recovered the winner's 201. The [process rehearsal](e2e/messaging_test.go) confirmed 500 on lost COMMIT acknowledgement, authorized replay with Catalog offline and denial after revocation. |
| C02 · Verified connection | With `GOFLAGS=-race` on `7e0593a`, the [loopback DNS test](contract/peer_dns_test.go) switched an IPv4 answer to IPv6, retired the first server and observed the same client recover in 30.116 s after 120 failed requests. The ordinary run took 30.132 s, also with 120 failures. TTL was one second. A separate child test executable switched addresses and back under overlapping roots with unchanged authority and SNI. [Trust controls](contract/peer_tls_test.go) covered failed authentication, recovery and marker exclusion. These timings describe one resolver setup. |
| C03 · Selection | At `822a81c` all 100 CLI and profile cases passed under race instrumentation. The [named peers case](../dev/repo/cli_test.go) caught swapped targets, an ambiguous or self-targeting listener and incomplete bindings. With the [PR selector](verification/test_pr_gate.py) on the disposable inventory, a Catalog change selected Calculations and Rates. A Rates change selected both consumers and Catalog. Standalone selected only itself. Native discovery, boundaries and static Linux amd64 contexts passed. Only Calculations, Catalog and Rates appeared in the focused product plan. Its build inputs contained no test helpers, credential files or dev tools. |
| C04 · Operations | On `6ad1c9f`, `python3 -IB dev/verify.py test source` with a fresh `REPO_SCRATCH` recorded 354 ordinary package race cases, nine probe cases and 75 process cases in each mode. The [fixture](adoption/testdata/messaging/clients/services/calculations/cmd/calculations/process_test.go) observed both lookups, exact complete and partial responses, both cancellations, recovery and an accepted response after listener closure. Free Quotes added zero business or health calls. Paid zero still called Rates. A later oversized reply returned an incorrect 503. On `7e0593a` all 75 process cases passed again in each mode, including 502 on both routes for oversized replies and measured virtual waits of 50 and 120 ms. |
| C05 · Ownership | A late Docker create originally failed the check and left one startup container. After confirming owner, project, role, image, state and ID, we removed that container. A 21-second delayed response on the corrected driver still failed the 20-second limit and left no container. The [Messaging image run](integration/messaging_images_test.go) then passed Catalog, Orders, publication, Audit and reconciliation. The contract, release and selector checks passed. |
| C05 · Local smoke | Standalone and Quotes passed `just smoke` at `0197874`. The disposable group `a1e996b` based on `7e0593a` passed `just up calculations`, `just probe calculations`, `just down calculations/calculations` and `just smoke calculations`. Stopping only Catalog preserved readiness and the rate-only preview. Stopping only Rates withdrew readiness. Both recoveries and the held two-call drain passed. In a separate disposable variant `912a009`, only Rates required Valkey. The driver provisioned Valkey 9.2.2 on private loopback, mounted credentials only on Rates and rejected interactive startup of that data group. Rates required an authenticated GET miss on startup and restart. |
| C05 · Interrupted startup | We interrupted the driver before the second peer started. The saved group listed only Calculations and Catalog. After confirming the driver had exited we cleared its stale lock and ran `down`. Both containers disappeared and an unrelated control container survived. On a subsequent Compose timeout an app appeared after cleanup. The next startup refused the conflict. Matching the original owner, project, image, mount and network allowed removal of that one stopped container. The full local smoke cycle above then passed. |
| C05 · Executable manifests | The separate image runs for `0197874` and `a1e996b` timed out fetching the Grype database. We retained the original OCI layouts, loaded them by digest into isolated loopback registries and ran `bash dev/smoke.sh verify` on separate copies of the original plans, image records and references. All six command instances passed, including Rates in both groups. The three product executable hashes matched the direct Linux amd64 builds. These independent runtime checks leave the full image gate separate. |
| C05 · Evidence controls | `verify_smoke` accepted the original records. Nine changes to a copy of the Calculations receipt failed validation. The controls removed outage, recovery or a whole peer, swapped identities, changed the image reference, config digest, YAML hash or index digest, or duplicated an ID. The original still passed. |
| C06 · Independent copy | On `7e0593a` a new `example.org/pricing` module used existing Go caches with workspace and proxy disabled, no replacements and filesystem access denied to the template checkouts. Changing the partial response to `missing: "offer"` failed the original assertion. Two regenerations from absent outputs preserved every binding, transport file and setting. The edited module passed vet, build and nine race cases. With Catalog unreachable, preview returned the new label and final returned 503. Restoring the original executable and saved settings returned a fee of 308 on both routes. The original and edited executable SHA-256 digests were `8c7d6f4e8d4a2f9b351343929acdd960987d8fdf6e05edcca0fdeda9673d4a6e` and `ede50a040fbfb017bc48c5e20cf623ab358fa7f752ae942cb02a00938ff0a63f`. |

These are local results. Hosted CI, native Linux hosts, deployed routing, workload identity rotation and recovery objectives require their own evidence. [Follow-up responsibilities](../docs/architecture/service-clients/README.md#for-the-next-session) cover user authorization, durable decisions and diagnostics.

## Protected runtime

[Decisions](../docs/decisions/foundation.md#protected-transports) · [Operator inputs](../docs/operations/README.md#protected-service-runtime) · [Independent adoption](../docs/development/README.md#use-a-pattern-in-a-product)

Use the [locked tools](../docs/development/README.md#set-up-the-tools), the Go environment from the justfile and local Docker. Run `just verify-change BASE_SHA` on a clean commit. The following focused checks exercise the protected executable and the existing durable examples. Set up the broker tools before the Orders cases.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local
go test -count=1 -tags foundation ./tests/contract
go test -count=1 -race -tags messaging -p=1 -json -timeout=10m \
  -run '^Test(ProtectedNotes|ProtectedImage|StartupReleasesSession|RecoveryCommands|WorkerAndRecoveryConfiguration|OrdersShutdown|MessagingReadiness|MessagingDraftDelivery)$' \
  ./tests/adoption/testdata/notes/cmd/protected ./tests/e2e ./tests/integration
```

### Follow-up after integrating the Invitations contract

The reviewed code is `83c6cf215d4b9b5d933c82edff0212d3e7ff482e`, based on `c5b2af7d05ee0477285eb053baebe1edcf4fd79a`. Local checks ran on macOS arm64 with Go 1.27.5 and Docker 29.8.2. The earlier image results below identify different revisions.

| Check | Result and scope |
| --- | --- |
| `just verify-change c5b2af7d05ee0477285eb053baebe1edcf4fd79a` | 343 race cases, 58 process cases and eight smoke helper cases passed. Contracts, lint, documentation links, the secret scan and runtime image checks for Quotes, Rates and Standalone passed. |
| [HTTP contract](contract/protected_test.go) | A new request carrying the verified identity reached the handler. Panics in verification returned a sanitized 500 on a matched request and an unsupported method. Each produced one correlated panic completion and span. The readiness check shared capacity and had a separate 250 ms ceiling. |
| [Transport](contract/peer_tls_test.go) | HTTPS and both RPC roles rejected TLS 1.2. The RPC client rejected a wildcard server identity that passed ordinary certificate verification. A deferred unary request reached its server deadline while its caller was still live. The server completed an admitted lookup and stopped with a paused peer connected. |
| [Startup and drain](e2e/protected_test.go) | The focused Messaging command above passed all 17 named cases. At the 7050 ms minimum for a five-second operation the process completed an admitted read and closed its database sessions. A blocked PostgreSQL query and an exhausted connection budget were distinguished from grant loss and overall startup expiry. A separate local TLS check observed a complete 503 and connection closure on an unfinished upload during TERM while a different admitted read succeeded. |
| [Data](data.md) | The complete Data verifier passed 51 cases in the run started on `71ef3a2`. After correcting rejected uploads and database timeout classification, `go test -count=1 -tags=data -run '^TestCache$' ./tests/integration` passed 19 cases including restart, rotation and recovery. |
| Independent use | Repeated the [Invitations copy](../docs/development/README.md#take-the-protected-operation) with `GOWORK=off`, generated the two bindings with staged goctl, verified no local replacements, built the new module and passed its race tests. Invitations uses its test identity and model. Protected Notes separately verifies the HTTPS command and actual PostgreSQL operation. |

The focused Linux arm64 Notes container used the [inline settings](integration/protected_test.go) with a 4550 ms shutdown budget. Its binary SHA-256 was `895872ebed7a0be6005e007c5bc14bf11d5481cc71101d8d3656b3f19adecb94`, its local image ID was `sha256:d506c936f755072cf29c059f50e4ed5589176c41e5094d7aee17007cddeda0bc` and its YAML SHA-256 was `5c026131f77440fb06fd2cd352e327034c3360ff1e980e5e0c6dc585d33acd02`. Only the test harness and in-process checks ran with race instrumentation. The executable and container used ordinary builds.

Three disposable Go overlays independently dropped the authenticated request, extended the readiness budget and skipped the cancellation check after binding. Each failed its targeted regression. This is a sample of three changes. See the [operating limits](../docs/operations/README.md#protected-service-runtime) for deployment checks. [Messaging startup and middleware](https://github.com/Dankosik/go-zero-backend-template/issues/199) have separate acceptance criteria.

### Local evidence from 21 December 2026

Go 1.27.5 on macOS arm64, Docker Engine 29.8.2 through OrbStack. The planning base was `63926c8`. The implementation checks used `a3f2b84f58525b35e73ae2faa4787f5ddc18d8dd` against `6344dba6de94a96e4e6c29046f5d64db3810c097` unless noted below. The final evidence edit changes this document only.

| Scope | Command and observations |
| --- | --- |
| Repository checks | `just verify-change 6344dba6de94a96e4e6c29046f5d64db3810c097` passed. The verifier counted 308 ordinary race cases, 50 race-instrumented process cases and eight smoke helper cases. Contracts, binding checks, lint, documentation links, secret scan and three runtime images passed. An earlier lint failure on optional JSON tags led to sharing the YAML checks while preserving the optional-store decoder. |
| Settings and process isolation | [Configuration cases](../internal/platform/local/config_test.go) and [process refusals](contract/process_test.go) include unknown and nested duplicate fields, alternate formats, invalid budgets and a blocked FIFO. With an empty environment the default Standalone YAML served 10 for 5 and exited cleanly on TERM. |
| HTTP and RPC | [Protected routes](contract/protected_test.go) check denial before handler entry, a later route, unavailable verification and TERM across listener startup. [Protected unary RPC](contract/peer_tls_test.go) checks both identities, missing credentials, TLS version, plaintext refusal, typed calls and reconnection on the original client. |
| Protected executable | The focused command above passed all 17 named cases. The harness and in-process cleanup check used race instrumentation. The child executable and image used ordinary builds. The [IPv6 process test](e2e/protected_test.go) used a five-second operation and seven-second wait. It refused bad trust, wrong role, authority and grants, an incompatible projection and a busy port. A stopped startup released the pool. Replacing expired verification and restoring lookup permissions recovered reads on the same process. A held read survived listener closure. |
| Data and cache | `python3 -IB dev/verify.py test data` with a fresh `REPO_SCRATCH` passed 51 named cases. [Data](data.md) includes PostgreSQL restart on the same application processes, both login roles over verified DNS, Valkey outage, interrupted writes and recovery on replacement. An earlier run failed when PostgreSQL did not come back during cache rotation. A diagnostic retry and two complete subsequent runs passed. The first failure's cause remains unconfirmed. |
| Drain and restart | [Orders](e2e/messaging_shutdown_test.go) returned 503 for new work on an existing connection during TERM and INT. The held caller received 201. After an independent observer established commit, KILL lost the response and a replacement recovered the original decision. [Notes](integration/probe/process_test.go) showed rollback on KILL before commit and one effect and receipt after retry. [Offline replay](e2e/messaging_test.go) preserved the response after checking current access. Revocation disclosed nothing. |
| Messaging scope | `python3 -IB dev/verify.py test messaging` with the pinned broker tools passed 270 named cases in 30 packages, including the 161 required cases. The run started on `71ae1122` and overlapped the optional-store loader edit. The 17 focused cases above independently cover the final revision's protected command, image, Orders and recovery paths. |
| S01 | Repeated the guide at `942072fe` in `example.org/measure` with checkout and source archive reads denied, existing Go caches, workspace discovery off and no replacement. Only staged goctl generation used its own explicit workspace. Regenerating routes and types preserved 26 files. The wrong multiplier produced 15 instead of 10. After the edit, −100 returned −200 and −101 changed from −202 to 400. Both INT and TERM gave 503 for readiness and new work on keep-alive, live 200, then exit 0. |
| Dependency control | The initial independent module selected `x/net` v0.58.0 and reported six govulncheck findings. The guide now selects the starter's v0.65.0. In a new copy, `go mod tidy -diff`, `go mod verify`, `go vet ./...`, build, 39 race cases and `govulncheck ./...` passed. The binary linked gRPC v1.84.0 and ran without a peer, store or credential. Porting only the final `load.go` preserved the other 25 files and passed the same checks, five startup refusals, HTTP boundary and both shutdown cases. |
| S12 | `just verify-images standalone/standalone` on `942072fe` selected only Standalone. `just verify-images` on `a3f2b84f` passed scans, runtime behavior and evidence for Quotes, Rates and Standalone on Linux amd64. Standalone's final binary SHA-256 was `9763cd6bfe110cf410f9f83a998ab4f25cef90b8972d37426be77a3035936ced`. In separate copies of both runs, a changed Standalone binary hash and an application database role on the smoke result each failed the evidence reader. Retain each run's own index, manifests and reports. |

**Protected image scope.** [TestProtectedImage](integration/protected_test.go) built `tests/adoption/testdata/notes/cmd/protected` for Linux arm64. A host client verified the HTTPS certificate and stored title through the loopback-published port. Invalid credentials returned 401, plaintext returned 400 and a wrong server name failed TLS. The application session used TLS and the API login. Marked data and addresses stayed out of process diagnostics, including native handshake errors. The nonroot container exited 0 on TERM with an idle TLS connection. The following identities belong to the focused run at `a3f2b84f`.

| Artifact | SHA-256 |
| --- | --- |
| Protected binary | `10015cc2db27b00b271412e409d9c659a2ad965e07bd3553d4c58afd43463d10` |
| Local Docker image ID | `37fdfdc2f02c8910b59b774f6afc78057eed37f571d0a216fa8c5386614783f1` |
| Inline service YAML in the image test | `1c083d03e8c455bf66a2f06c6f604e77ccfaa818ed85c60feeed8b2ab7de921e` |

The fixture has a local smoke result only. It has no S12 release index, distribution package or deployment approval. The default services remain anonymous. Native Linux host behavior, production DNS, certificate authority and identity provider, RPC bind redaction, sustained capacity and the [Invitations rollout](../docs/roadmap.md#p1-create-a-protected-resource) remain open.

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
