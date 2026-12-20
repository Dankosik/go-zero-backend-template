# P0.4 Report the operations a service can serve

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Lifecycle](../../operations/README.md#lifecycle) · [Database readiness](../../decisions/011-postgres.md)

**Goal.** A remote-only API loses readiness during a required peer outage. A service that can actually replay a saved decision locally keeps that path available. Installing a key parser and a receipt table establishes no such path by itself.

**Prerequisites.** Independent of the other P0 tasks. A and B use different applications and can proceed in parallel. C needs both sets of readiness expectations. Use the existing disposable Orders identity and permissions. P1 login and broader service discovery can proceed separately. Recheck the remote fixture if P1.4 changes how Double is generated.

## A. Align the generated API and its smoke contract

From a committed starter, choose an unused absolute `DEST` outside the checkout. Install the pinned generators and use the [isolated data setup](../../../deploy/README.md#data-commands) for the application database.

```sh
go run ./dev/generator new-project example.org/peercheck "$DEST" --idempotency
cd "$DEST"
just tools
just add-service maths rpc
just add-service calc api --rpc-client=maths --idempotency
```

[The Double operation](../../../dev/templates/api-double.go.tmpl) calls Maths for each valid request. [The generated context](../../../dev/templates/context.go.tmpl) currently omits the peer check with idempotency selected. [The smoke template](../../../dev/templates/api-smoke.go.tmpl) follows the same assumption and can wait through an initial unavailable response.

- Derive readiness from required operations and storage. Keep connection ownership, deadlines, liveness and draining intact. Change the smoke expectation with the runtime behavior.
- **Decision to settle.** A configured client can have a custom contract for which [the renderer](../../../dev/generator/render.go) leaves Double local. Define the readiness rule for that case and test it separately. The presence of a client or a feature flag cannot establish that the current operation calls the peer.
- Review [probe callers](../../../internal/probe/http.go) and [their tests](../../../internal/probe/http_test.go) before retiring any helper. Remove retries that conceal false readiness. Preserve legitimate replay probes and avoid retrying writes in smoke tests.

**Accept.** Test remote Double with and without idempotency. With the database healthy, start with Maths absent, start it, stop it and restore it. Observe these outcomes once each connection state settles.

| Peer | Liveness | Readiness | Valid Double request |
| --- | --- | --- | --- |
| Available | 200 | 200 | 200 and 10 for input 5 |
| Unavailable | 200 | 503 | Bounded 503 for an unavailable peer, with no local substitution |
| Recovered | 200 | 200 | Correct result without restarting Calc |

A local-only API keeps working without a peer. Loss of required database access still closes readiness. Exercise the generated smoke test, including outage and drain, against the built image.

## B. Preserve real local replay

Use the [Orders context](../../../tests/adoption/testdata/messaging/services/orders/internal/svc/servicecontext.go), [readiness checks](../../../tests/e2e/messaging_readiness_test.go) and [delivery rehearsal](../../../tests/e2e/messaging_test.go). Orders checks the actual replay projection under the serving login. Keep that service-owned decision.

**Accept.** Save a draft and stop Catalog. A matching authorized retry returns the saved 201 response without a new Catalog lookup, draft or obligation. A new intent fails within its existing budget. A different caller cannot retrieve the saved result. Remove a required replay read permission and observe readiness fail even when a database ping succeeds. Restore access and confirm recovery. A stopped Catalog alone must still allow startup with a usable replay store.

## C. Check adoption and document the change

Exercise a fresh generated API and an edited product adding idempotency through [component preview](../../../dev/component.md). Regenerate twice. Verify that edited contexts and probes survive or that an overlapping change stops before writing. Run the relevant [Messaging checks](../../../tests/messaging.md) for B with Docker available.

**Exit.** Update both the durable command instructions and the smoke guidance in the [product guide](../../../dev/templates/product.md). Show existing adopters which editable readiness and probe decisions to review together. Do not promise that regenerating bindings rewrites an existing service’s policy.
