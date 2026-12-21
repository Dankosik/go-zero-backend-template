# P0.5 Check a product with the tools it needs

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Setup](../../development/README.md#set-up-the-tools) · [Tool ownership](../../decisions/003-distribution.md)

**Goal.** Check the tools required for the selected contracts before modifying any output. Full verification checks all pinned tools.

## Exercise selected generation

Use the [tool guide](../../../dev/README.md#mapping-goctl-to-this-repository) and the [binding tests](../../../tests/compatibility/test_bindings.py). Keep PATH and the local tool directory independent of inherited installations.

| Selection | Expected behavior |
| --- | --- |
| Plain worker | Build with Go. No generation tools required. |
| HTTP | `just tools --api` installs goctl. `just generate http` works without RPC plugins. |
| Events only | Buf and protoc-gen-go suffice. No gRPC plugin is required. |
| RPC | Omit a required tool and verify regeneration fails before any output changes. Restore it and repeat successfully. |
| All | `just verify-tools` checks the complete set. `just check` compares the bindings for the project's actual contracts and verifies both Go modules. |

A stale binding or a mismatched tool must fail the relevant check. Regeneration after a logic edit preserves the edited implementation, tests, migration history and bindings owned by other contracts.
