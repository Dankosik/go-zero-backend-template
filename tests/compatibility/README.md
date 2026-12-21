# Contract and reader compatibility

Use `buf lint` for current schemas and `just check` for reproducible bindings and Go tests. A product owner compares its schemas with the last supported release before rollout.

* Inspect removed commands and changed peers. A Git deletion cannot stop a deployed process or prove its work has drained.
* Review HTTP source changes at the operation boundary. The [process suite](../contract/foundation_test.go) exercises the actual HTTP and RPC services.
* Lint Protobuf and compare descriptors using FILE compatibility. Check RPC and event history independently. The first schema establishes a baseline. Removing the last supported schema requires an explicit retirement decision.
* Keep readers for [stored jobs](jobs/) and [events](events/) for as long as a live database, broker or recovery procedure can present those inputs. Exercise [retained history](messaging/README.md) on disposable infrastructure.

A product releasing a new binary must check its own callers, saved work and rollback window. Repository checks cannot authorize rollback or establish which binaries are deployed.
