# Shared test support

[Catalog](../../internal/platform/README.md) · [Verification plan](../README.md)

The [adoption checks](adoptiontest/), [OIDC issuer](oidc/), [mutual TLS certificates](mtls/), [payment provider simulator](paymenttest/), [process probes](probe/) and [retained payload checks](retained/) belong to the test suite. Leave them here when copying platform packages. Pass module-relative SQL paths to `identitytest.Apply` and `identitytest.ReadSQL`.

Provide reusable assertions for actual mounted HTTP handlers, loopback RPC calls, transaction rollback, broker redelivery and shutdown. Resource helpers own unique database, stream, port and network allocation plus bounded cleanup. Never reuse a developer's persistent stack for destructive tests.

Keep business expectations in the owning service. A shared suite can assert a problem response and status. Orders must also assert the same draft ID, unchanged snapshot and absence of a second event. Keep fixtures synthetic, failures diagnostic and recovery observable from the next caller.
