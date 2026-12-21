# P1.4 · Service client implementation tasks

[Design and evidence](README.md) · [P1 roadmap](../../roadmap.md#p1-create-a-protected-resource) · [Verification](../../../tests/README.md) · [Contribution rules](../../development/contributing.md)

All six outcomes passed locally. The [local verification record](../../../tests/foundation.md#named-service-clients) identifies the implementation revisions, failure and recovery observations and outstanding checks. The integration base includes P1.1 and P1.3. Temporary credentials and controlled services stay outside product builds.

## Dependencies and integration choices

| Task | Required result |
| --- | --- |
| C01 · Deadline and error semantics | Existing HTTP contract and Orders fixture. Independent of new network settings. |
| C02 · Trusted connections and address changes | P1.1's validated listener, target, workload trust and drain contract for the network path. |
| C03 · Named consumers and inventory | The agreed P1.1 field and validation rules. The isolated local path can proceed without C02's DNS work. |
| C04 · Two operations under failure | C01's budget, C02's transport and C03's typed settings. |
| C05 · Verified image group | C03's deterministic plan and C04's runnable operation and failure expectations. |
| C06 · Independent adoption and handoff | C04's tested source and C05's verified image and recovery records. |

**Integration order.** C01 supplied the shared read budget. C02 and C03 used P1.1 independently. The [two-operation example](../../../tests/adoption/testdata/messaging/clients/README.md) combines the caller with both contracts. Check its image group separately from the template commands.

**Decisions.** Reuse P1.1 configuration, endpoint validation and TLS constructors. Preserve [Quotes problems](../../../api/foundation.md#http-problems). Follow the [example readiness policy](README.md#readiness-images-and-recovery) for this exercise. Products choose which operations must stay routable. Time limits, DNS convergence and certificate rotation remain deployment inputs.

## C01 · Preserve the caller's time and return the right error

**Goal.** Leave a single reserve for local completion and distinguish an expired Catalog lookup from an unavailable service.

Work through the [client interceptor](../../../internal/platform/peer/client.go), [Orders operation](../../../tests/adoption/testdata/messaging/services/orders/internal/logic/draft.go) and [mounted handler](../../../tests/adoption/testdata/messaging/services/orders/internal/handler/draft_test.go). Follow the [budget contract](README.md#time-cancellation-and-writes). Replace the caller's subtraction of the transport default with a single operation reserve. Use native child timeouts for shorter calls. Preserve one application attempt, parent cancellation and the second lookup for a concurrent winner.

**Accept when**

- [x] A server observes the expected deadline. With a 400 ms cap and 900 ms completion reserve, remaining times of 1,800, 1,200 and 950 ms yield 400, 300 and 50 ms respectively. At 900 ms or below, or after cancellation, no call starts.
- [x] A 1,000 ms parent with a 300 ms reserve gives 700 ms before a tighter cap. A 120 ms child inside that stage receives 120 ms. An ordinary call with 100 ms remaining still leaves 50 ms. An optional limit cannot silently remove that reserve.
- [x] Hold a real Catalog request past its deadline with the parent live. With no saved winner, observe HTTP 504 `timeout` and no draft, receipt or publication. An unavailable Catalog yields 503 `dependency_unavailable`. Restore Catalog and succeed. Preserve 500 `outcome_unknown` after an uncertain commit.
- [x] A permitted matching replay succeeds with Catalog offline and makes no business lookup. A revoked caller learns no saved result. Check durable state with the existing [Orders rehearsal](../../../tests/e2e/messaging_test.go). Keep transaction design with P1.7.

## C02 · Reach the intended service across an address change

**Goal.** Let an application reach a verified peer through a nonblocking zrpc connection and recover when the address changes.

Extend [client](../../../internal/platform/peer/client.go) and [server](../../../internal/platform/peer/server.go) setup under the [network contract](README.md#address-changes-and-service-identity). Preserve size and concurrency limits, sanitized status, unary health and cancellation. Reuse P1.1's trust inputs. Apply one resolver mode per connection. Keep the existing go-zero transport and native generated client interface.

**Accept when**

- [x] Missing or unusable local trust material stops startup before serving. Valid settings with an unreachable peer permit startup. Plaintext works only on the explicit isolated local path.
- [x] Verified client and server identities succeed over TLS 1.3. Reject a different service from the same CA, wildcard-only SAN, expired credential, foreign CA and unauthorized caller before business work. Confirm the valid pair still works. Check that HTTP credential markers stay out of RPC metadata and logs.
- [x] Change only the configured destination, restart the same binary and observe the new responder with unchanged expected identity. Separately change a DNS answer behind one name and retire the old server. Observe the same running client reach the new responder. Record failures and elapsed time independently of DNS TTL.
- [x] Demonstrate the configured peer identity remains authoritative when the routing name differs. No insecure fallback or automatic application retry occurs. Document the working rollback to the prior address and valid trust.

## C03 · Migrate real consumers and discover every named peer

**Goal.** The same settings identify the dependencies used by application code, command discovery and image selection.

Migrate [Quotes settings](../../../services/quotes/etc/quotes.yaml), [config](../../../services/quotes/internal/config/config.go), [context](../../../services/quotes/internal/svc/servicecontext.go) and [handler](../../../services/quotes/internal/handler/quotehandler.go) to `Peers.Rates` and a typed `Rates` field. Migrate [Orders](../../../tests/adoption/testdata/messaging/services/orders/cmd/orders/main.go) to `Peers.Catalog`. Update the local and controlled configurations, E2E fixtures, probes and guides together. Remove the old singular input. Keep generated files under their standard tools.

In [data.go](../../../dev/repo/data.go) match each name to the local RPC owner and listener. Compare canonical IDs with the actual [binding imports](../../../dev/repo/packages.go) on native and static Linux builds. Reuse the [inventory](../../../dev/repo/discover.go), [context selector](../../../dev/repo/context.go) and [reverse consumer selection](../../../dev/pr_gate.py). Keep the scope to direct API-to-RPC dependencies.

**Accept when**

- [x] A zero-peer Standalone, one-peer Quotes and one-peer Orders still start with their respective resources. Neither a missing peer nor an unknown, duplicate or case-ambiguous field can select a different connection. Exercise `Rates/rates`, `Target/target` and timeout aliases through both application and tooling.
- [x] In an isolated product tree, two bindings produce exactly the two expected peer IDs in stable order. Reject swapped targets even with unchanged imports, missing providers, unused settings, undeclared bindings, ambiguous listeners and cross-service imports.
- [x] Run `just list-targets --json`, `go run ./dev/repo boundaries` and the [S03 checks](../../roadmap/simplification/03-command-inventory.md). A focused image plan for the consumer includes both providers. Changing either provider selects its consumer and sibling dependency. Standalone stays independent. Inspect the Linux inputs and resulting binaries.

## C04 · Serve final and preview requests through the same two clients

**Goal.** A caller can tell a complete calculation from a safe partial result and a failed operation.

Build the [two-operation example](README.md#one-operation-two-policies) in an isolated adoption fixture. Generate the existing Rates and Catalog contracts into that product's own module. Respect Go `internal` boundaries and the repository's exclusion of `testdata` from runtime inputs. Keep synthetic servers and process controls in the fixture. Add no permanent demo service or Invitations dependency.

**Accept when**

- [x] Mounted HTTP calls reach the two distinct unary methods and expected listeners. Inspect inputs, counts and values. With 12,345 minor units and 250 basis points both responses include a fee of 308. Force each failure in the design table and verify the exact status, problem code or omitted fields. Restore each peer separately without restarting the caller.
- [x] Stall the optional read while Rates succeeds. Only the preview may finish with the verified rate alone. Fail Rates while Catalog is active and observe cancellation. Cancel HTTP with both active, observe both server contexts end and complete the next request successfully.
- [x] Exercise unavailable-at-startup, partial constructor failure and shutdown. Observe release of the first connection if the second setup fails. Send TERM with both calls held, check live 200, ready 503 and new work refused, observe listener closure, release both calls and receive the accepted response before exit 0.
- [x] Run the [process tests](../../../tests/foundation.md#reproduce) with race instrumentation on both the test and the child binary. Count health separately from business calls. Free Quotes adds neither. A direct Go build runs the same rule with no peer settings, network imports, client construction or RPC server. A paid quote for a zero amount still requires Rates.

## C05 · Verify the entire image group and its recovery

**Goal.** The repository can prove which images handled each request, which dependency stopped and whether it recovered.

Update [plan loading](../../../dev/internal/probe/plan_test.go), [container ownership](../../../dev/internal/probe/compose_test.go), [store preparation](../../../dev/internal/probe/data_test.go), [runtime probes](../../../dev/internal/probe/runtime_test.go) and [HTTP checks](../../../internal/probe/http.go) as one protocol. Replace singular peer state and `SMOKE_PEER` with identity-keyed inputs. Keep operation expectations in service-owned probes. Verify the complete unique set in [contracts.py](../../../dev/contracts.py) and [evidence.py](../../../dev/evidence.py). Preserve existing database roles, worker lifetimes and [cleanup safeguards](../../../deploy/README.md#recovery).

**Accept when**

- [x] Exercise zero, one and two peers through the actual build, local smoke and [image verification](../../operations/release.md#select-the-scope) paths. Use a disposable product tree for the three-image group. Each process runs its intended binary and configuration. No peer key, fixture helper or tool enters the application image.
- [x] Start all peers, stop one, assert liveness, readiness and actual operation results, restart it, check recovery, then repeat for the other. Hold both controlled calls across drain. Exercise interactive up, probe and down for the stateless group and verify disposable store selection for a data-backed peer.
- [x] Match each ID, ref, digest and configuration to the plan. Removing one peer's outage or recovery result, swapping identities or substituting a duplicate fails verification. Cover the [contract](../../../tests/compatibility/test_contracts.py) and [release](../../../tests/compatibility/test_release.py) readers.
- [x] Interrupt startup after one peer starts. Recover only the owned group, preserving unrelated containers. Rebuild and rerun successfully. Check the existing [Messaging image fixture](../../../tests/integration/messaging_images_test.go) and single-peer [Quotes probe](../../../services/quotes/smoke/quotes/smoke_test.go) still work.

## C06 · Hand off a reusable implementation

**Goal.** A second product can own the source, change the business rule and operate the selected clients independently.

Follow the [adoption guide](../../development/README.md#use-a-pattern-in-a-product) and [handoff rules](../../decisions/007-release.md). Carry forward C04's fixture and C05's results. Keep edits, recovery and operating instructions with their owners.

**Accept when**

- [x] With the template checkout unavailable, workspace discovery disabled and no local replacement, regenerate bindings twice, build and run the edited operation and its tests. Change an operation's optionality or presentation rule without touching transport. Verify the change through a real failure and recovery.
- [x] Document listener and peer inputs, expected identities, health and routing policy, certificate overlap, drain and reversal. Restore known-good settings and compatible artifacts in the disposable environment. Keep real deployment checks with infrastructure.
- [x] Update [runtime decisions](../../decisions/foundation.md), [repository checks](../../decisions/009-repository.md), [deployment guide](../../../deploy/README.md) and [verification evidence](../../../tests/foundation.md) for implemented behavior. Hand off [P1.6–P1.8 responsibilities](README.md#for-the-next-session). Report local, hosted and deployment evidence separately. Update roadmap status only for observed results.
