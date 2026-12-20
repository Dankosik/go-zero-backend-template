# First-release compatibility

Run `just contracts <base-commit>` from a clean checkout after installing the [pinned tools](../../dev/README.md). The full gate also checks generation and the mounted [HTTP and RPC behavior](../contract/foundation_test.go).

## What the repository checks

Use `just schema` for local STANDARD lint. Inline lint ignores cannot suppress a violation. Run `just contracts <base-commit>` against a distinct ancestor for the independent policy and mixed-version checks. Full source and focused regeneration both run `just generate` twice. Each pass requires a successful Git status and a clean checkout, including untracked outputs. If Git fails, repair checkout access and rerun from the tested revision.

* Compare the command directories and RPC client profiles from both Git trees with the tested target plan. Removed commands and changed peers need owner review. Removing a process from Git never stops a deployment.
* An API owns `api/http/S.api` and an RPC provider owns `api/proto/S/v1/S.proto`. Any producer, including a worker, can also own `api/events/S/events/vN/*.proto`. The gate checks the producer against primary commands in both trees and reports changed event paths for review. RPC and event compatibility use separate descriptor images so the loss of the last event cannot hide behind an unchanged RPC.
* Read the baseline as data. Build descriptors from regular Git blobs in fresh directories. Enforce STANDARD lint and FILE compatibility independently of changes to the checkout's Buf configuration. A first schema starts a baseline. No schemas on either side is explicit in the report. Removal of a supported schema blocks the gate.
* Report new or changed HTTP source blob IDs for owner review. The examples below exercise concrete wire behavior. No general OpenAPI diff or automated approval is implied.

## Template fixture

`testdata/` freezes the RPC schema, client adapter, server logic, standalone operation and configurations from the foundation. The runner generates the old bindings from that schema. Go build overlays use them with the frozen adapters and today's platform and transport assembly. The tested version uses the checkout unchanged. A third build adds and sends optional fields in both RPC directions. The original and additive RPC executables must differ.

For each successor, keep one process running while replacing its peer. Probe readiness on peer loss and recovery, valid prices and rounding, explicit zeros, missing values, methods and public error codes. End each transition by restarting the saved binaries with the same configuration. Also restore the standalone HTTP process after testing its successor. Configurations use unique loopback ports for the run.

`compatibility.json` records hashes and observed combinations. This is a local first-release fixture. It cannot authorize rollback or establish compatibility with a previously published image. Replace the fixture with preserved releases, their configurations and verified identities when they exist. A generated product owns its own historical examples and keeps the generic source checks.
