# Verification plan

[Examples](../examples/README.md) · [CI](../.github/workflows/README.md) · [Local setup](../docs/development/README.md#set-up-the-tools)

Check what the caller sees and what survives the failure. Pair each failure case with a successful control. A response alone cannot establish that a database committed or a subscriber applied the effect.

## Test ownership

| Run from the repository root | Scope |
| --- | --- |
| `just test` | Untagged race tests including package tests, [HTTP and unary process contracts](foundation.md). No Docker or external service. |
| `just test-integration` | Adds the `integration` tag for disposable PostgreSQL, Valkey and NATS, [data](data.md), [authorization](authorization.md), [messaging](messaging.md) and [independent adoption](adoption/invitations_adoption_test.go). Requires Docker. |
| `just test-keycloak` | Opt into the `keycloak` tag for [Keycloak and Chrome](authentication/keycloak/README.md), including real provider login, logout and rotation. |

The [test runner](../dev/check_no_skip.py) rejects skipped tests, unfinished results and runs with no passing test. A package that has no test files cannot supply a pass. A focused `go test` is useful for iteration. Record the package, tags, name filter and any unverified modes.

Keep portable checks beside their implementation. Put example-specific database, issuer and failure exercises in the example's `integration/` directory. Only test harnesses use [shared fixtures](fixtures/). The [authentication tests](authentication/) cover Bearer access and browser sessions. [Contract](contract/), [integration](integration/), [end-to-end](e2e/), [resilience](resilience/) and [compatibility](compatibility/) checks cross package or process boundaries. See [Messaging qualification](../docs/architecture/messaging/qualification.md) for release limits.

The matrix below includes design targets for future capabilities and checks that need a deployment. See the [roadmap](../docs/roadmap.md#current-state) for implementation status.

## Minimum failure matrix

| Intervention | Evidence to inspect |
| --- | --- |
| Reject an unauthorized malformed request | No business code runs and no prior result is exposed. Verify rejection before reading an announced body. |
| Send duplicate JSON keys, unknown fields, a second document or an oversized chunked body | Stable error and zero side effects. Include a valid request exactly at the limit. |
| [Fail Catalog repeatedly and replay a saved draft](../docs/patterns/research/circuit-breaker.md#what-would-demonstrate-isolation) | Replay still reaches the local lookup. New orders fail within the dependency budget. |
| Race two equal requests and a conflicting request | One draft and one publication obligation. Equal requests recover the original result. Conflicting input never replaces it. |
| Drop the commit reply after a real write | Retry with the same key recovers committed state. Also test a confirmed rollback. |
| Roll back the producer or fail enqueue | Neither draft nor job survives. With a successful commit and offline broker both survive. |
| Stop the relay after PubAck and before completion | Retry with the same event ID. Verify a duplicate beyond the broker window still applies once locally. |
| Crash a consumer before commit, then after commit before ACK | First case rolls back and applies on retry. Second case skips the already committed effect. |
| Exhaust retries on a malformed message | A visible recoverable record survives and authorized redrive keeps the original identity. |
| [Lose a provider response after successful payment](../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) | Resolve through the existing provider reference. No second charge and no premature stock release. |
| Pause Valkey or the telemetry collector | Bound waiting, preserve authoritative outcomes and recover after restart. Repeat on Redis before advertising compatibility. |
| Send synthetic secret markers through failures, including 404, overload and RPC errors | No raw marker in logs, traces, metrics, problem responses or uploaded evidence. Inspect source output before collection. |
| Change River maintenance leader with old job kinds outstanding | Recovery still recognizes every kind. Exhausted and cancelled obligations survive automatic cleanup until explicit disposition. |
| [Delay a former owner’s write](../docs/patterns/research/distributed-lock.md#how-to-test-the-handoff) when a service uses a lease across systems | After confirmed handoff the resource rejects the old grant and accepts a valid write from the successor. Repeat after resource failover. |
| Lose history during a deployment restore | The [operator](../docs/operations/restore.md) fences effects and rehearses reconciliation across the product’s recovery window. This requires deployment evidence. |
| Delay a draft across process boundaries | Verify trace links, one ingest path per signal, actionable backlog alert delivery and resolution under the [production reference](../docs/technology.md#observability). |
| [Resume a list after deleting the boundary item](../docs/patterns/research/cursor-pagination.md#how-to-challenge-the-promise) | The next tied item remains reachable through another gateway. For a promised snapshot, compare all IDs and values with one read at the original revision. |
| Exercise exported signals | Use a disposable Collector file sink for count, traceparent and marker assertions. Verify first delivery shares the trace, retries link to it and Grafana navigates both ways on the complete profile. |
| Replay changed event bytes or metadata under one identity | Refuse a second effect and retain the evidence in quarantine. Verify a missing advisory cannot hide an unresolved final delivery. |
| [Drain a process with active work](../docs/patterns/research/graceful-shutdown.md#how-to-challenge-the-handoff) | Stop admission first, join or leave work recoverable, then release dependencies. |

## Developer and release checks

`just check` adds generation, static checks and builds to the untagged suite. Run the integration suite against prebuilt binaries. Run `bash dev/smoke_image.sh` separately to test the [Dockerfile](../build/Dockerfile). The [backend handoff](../docs/operations/release.md) belongs to the adopting product.

Repeat the [source adoption example](../docs/development/README.md#use-a-pattern-in-a-product) in a new module. Run it independently and change one operation. Confirm the original test rejects the wrong result. Review later fixes against the product’s own rules, privileges and migration history.

Match the check to the adoption path. The [Invitations test](adoption/invitations_adoption_test.go) checks which dependencies remain after copying selected packages. With the whole library, a module can retain River even when an API uses no jobs. Check the API's actual imports and built binary separately. In either case keep the product independent of this checkout and verify that unused integrations add no startup requirements.
