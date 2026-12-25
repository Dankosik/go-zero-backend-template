# Verification plan

[Examples](../examples/README.md) · [CI](../.github/workflows/README.md) · [Local setup](../docs/development/README.md#set-up-the-tools)

Inspect both caller responses and durable state after every failure, paired with a positive control; a reply alone never proves a commit or subscriber effect.

## Test ownership

| Command (repo root) | Scope |
| --- | --- |
| `just test` | Untagged `-race` package checks and [HTTP/unary contracts](foundation.md). No Docker. |
| `just test-integration` | `-tags=integration` against disposable PostgreSQL, Valkey and NATS: [data](data.md), [authorization](authorization.md), [messaging](messaging.md), [adoption](adoption/invitations_adoption_test.go). Requires Docker. |
| `just test-keycloak` | Opt-in `-tags=keycloak` for [Keycloak and Chrome](authentication/keycloak/README.md): real login, logout, rotation, delegation. |

* **Runner & focused `go test`:** [`check_no_skip.py`](../dev/check_no_skip.py) rejects skipped tests, unfinished runs and packages with zero passes (empty packages cannot supply a pass). For focused runs, match [justfile](../justfile) (`export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local`) and record package, tags, filter and unverified modes.
* **Layout:** Keep portable tests beside implementation, example-specific DB/issuer/fault checks in `integration/` and [shared fixtures](fixtures/) in harnesses only. Cross-boundary suites: [authentication](authentication/) (Bearer + browser sessions), [contract](contract/), [integration](integration/), [end-to-end](e2e/), [resilience](resilience/), [compatibility](compatibility/).
* **Disposable boundary:** Local Docker/loopback checks verify single-host behavior on synthetic inputs; they do not qualify target hosts, production capacity/SLOs, HA failover, ingress drain, live observability/alerts or deployment handoff ([messaging qualification](../docs/architecture/messaging/qualification.md), [roadmap](../docs/roadmap.md#current-state)).

## Test design and placement

Give each invariant one owner at the real boundary that makes the promise. Keep a test only if a plausible bug in handwritten production code turns it red and slips past the owning layer (Deletion Test and Mutation Mental Test).

| Layer | Owns | Do not duplicate here |
| --- | --- | --- |
| `internal/platform/<pkg>` | Standalone Docker-free contract of the package itself for [ADR 003](../docs/decisions/003-distribution.md) copy-out (every platform package must pass untagged `just test`). | Harness imports (`tests/fixtures/`), cross-service flows. |
| `examples/<svc>` | Example business rules, SQL schema, role grants and wiring. | Platform matrices (`providerhttp`, `recovery`, `jobs`, `mail/resend`, `outbox/relay`, `delegation`, `tlsroots`, `secretfile`), checked-in YAML echo tests or past-revision upgrade rehearsals (ADR 003). |
| `tests/{contract,authentication,integration,e2e,messaging/database,resilience}` | Cross-boundary and cross-process contracts (`tests/e2e` runs real processes only). | Direct DB calls in `tests/e2e`; unit validation via spawned binaries when an in-process check covers the same contract. |
| `tests/adoption` | ADR 003 copy/build/regeneration recipes and container boundaries (`deploy/`, restarts, signals, rollouts). | Example business suites or self-tests of `tests/fixtures/` / `probe/` helpers. |

* **Falsifiable assertions:** Pair every negative or guard test with a positive control so an unconditional refusal fails red. For redaction checks, include alphanumeric, UUID, `Bearer` and JWT canaries rather than markers relying on `@`, `.` or `:`.
* **Real seams, no theater:** Keep `ctx` live until the code under test runs; exercise TLS/protection through `web.NewProtected` rather than `httptest.NewTLSServer` bypasses; avoid testing stdlib, generated code or harness fixtures without exercising production code (outside unit tests of shared harnesses under `tests/fixtures/`).
* **Shared containers and deterministic waits:** Share one disposable PostgreSQL/NATS/Valkey cluster per integration file or package with isolated data instead of spinning up a cluster per test. Synchronize async callbacks and background states (such as `nats.ErrorHandler`, `ConsumerInfo` or telemetry export) with explicit barriers or state polling instead of fixed `time.Sleep`.
* **Registered build tags only:** Use only `integration`, `keycloak` or OS tags (`unix`/`linux`/`darwin`) in `*_test.go` ([`check_boundaries.go`](../dev/check_boundaries.go) rejects unregistered tags so suites cannot go silent outside CI).

## Minimum failure matrix

Includes implemented checks, future targets and deployment-only evidence.

| Intervention | Evidence to inspect |
| --- | --- |
| Unauthorized malformed request | Zero business code runs; no prior result exposed; rejected before reading announced body. |
| Duplicate JSON keys, unknown fields, second document or oversized chunked body | Stable error, zero side effects, plus valid control exactly at the limit. |
| [Fail Catalog repeatedly and replay saved draft](../docs/patterns/research/circuit-breaker.md#what-would-demonstrate-isolation) | Replay reaches local lookup; new orders fail within dependency budget. |
| Race two equal requests and one conflicting request | One draft and one publication obligation; equal requests recover original result; conflict never replaces it. |
| Drop commit reply after real write | Retry with same key recovers committed state; also test confirmed rollback. |
| Roll back producer or fail enqueue | Neither draft nor job survives; with committed write and offline broker both survive. |
| Stop relay after `PubAck` before completion | Retry keeps same event ID; duplicate past broker window still applies once locally. |
| Crash consumer pre-commit, then post-commit pre-ACK | First rolls back and applies on retry; second skips already-committed effect. |
| Exhaust retries on malformed message | Visible recoverable record survives; authorized redrive preserves original identity. |
| [Lose provider reply after successful payment](../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) | Resolve via existing provider reference; no second charge or premature stock release. |
| Pause Valkey or telemetry collector | Bounded waits, preserved authoritative outcomes, post-restart recovery; repeat on Redis before claiming compatibility. |
| Synthetic secret markers through 404, overload and RPC errors | No raw marker in logs, traces, metrics, problem bodies or uploaded evidence; inspect source output pre-collection. |
| Change River maintenance leader with old job kinds | Recovery recognizes all kinds; exhausted/cancelled obligations survive cleanup until explicit disposition. |
| [Delay former lease owner’s write](../docs/patterns/research/distributed-lock.md#how-to-test-the-handoff) | Post-handoff resource rejects stale grant and accepts successor write; repeat after resource failover. |
| Lose history during deployment restore | [Operator](../docs/operations/restore.md) fences effects and rehearses reconciliation across product recovery window (deployment evidence). |
| Delay draft across process boundaries | Trace links, single ingest path per signal, actionable backlog alert delivery and resolution ([observability](../docs/technology.md#observability)). |
| [Resume list after deleting boundary item](../docs/patterns/research/cursor-pagination.md#how-to-challenge-the-promise) | Next tied item reachable via another gateway; promised snapshot matches single read at original revision. |
| Exercise exported signals | Disposable Collector file sink checks counts, `traceparent` and redaction; first delivery shares trace, retries link to it, Grafana navigates both ways. |
| Replay altered event bytes or metadata under one ID | Refuses second effect, retains evidence in quarantine; missing advisory cannot hide unresolved final delivery. |
| [Drain process with active work](../docs/patterns/research/graceful-shutdown.md#how-to-challenge-the-handoff) | Stop admission first, join or leave work recoverable, then release dependencies. |

## Developer and release checks

* `just check` adds generation, static checks and builds to `just test`; run integration tests against prebuilt binaries and `bash dev/smoke_image.sh` for the [Dockerfile](../build/Dockerfile). Adopting products own the [backend handoff](../docs/operations/release.md).
* Repeat the [source adoption example](../docs/development/README.md#use-a-pattern-in-a-product) in a new module, mutate one operation, confirm the original test fails and review later fixes against product rules, grants and migrations.
* [`invitations_adoption_test.go`](adoption/invitations_adoption_test.go) checks remaining dependencies for selective-package copies; whole-library adoption can retain River in `go.mod` even for jobless APIs, so verify actual imports, built binary and zero unused-integration startup requirements independently.
