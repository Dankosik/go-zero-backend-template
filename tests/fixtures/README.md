# Shared test support

[Catalog](../../internal/platform/README.md) · [Verification plan](../README.md)

Keep these test-only fixtures here when copying `internal/platform` packages: [`adoptiontest/`](adoptiontest/) (module adoption), [`authorization/`](authorization/) (invitations SQL), [`broker/`](broker/) (JetStream), [`mailtest/`](mailtest/) (Resend simulator), [`mtls/`](mtls/) (mTLS certs), [`oidc/`](oidc/) (local OIDC), [`paymenttest/`](paymenttest/) (payment simulator), [`pgtest/`](pgtest/) (disposable PG), [`probe/`](probe/) (HTTP/RPC/store probes) and [`retained/`](retained/) (retained payloads). Pass module-relative SQL paths to `identitytest.Apply` and `identitytest.ReadSQL`.

* **Harness isolation:** Reusable assertions cover mounted HTTP handlers, loopback RPC, tx rollback, broker redelivery and shutdown. Resource helpers own unique DB/stream/port/network allocation and bounded cleanup—never reuse a developer's persistent stack for destructive tests.
* **Service assertions:** Keep business expectations in the owning service (shared suite checks status/problem; Orders checks draft ID, snapshot and zero duplicate events). Keep fixtures synthetic, failures diagnostic and recovery observable from the next caller.
