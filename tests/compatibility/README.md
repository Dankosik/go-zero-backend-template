# Contract and reader compatibility

Run `buf lint` for schemas and `just check` for reproducible bindings and Go tests. Compare schemas with the last supported release before rollout.

* Inspect removed commands and changed peers—Git deletion neither stops deployed processes nor proves drained work.
* Review HTTP changes at the operation boundary; the [process suite](../contract/foundation_test.go) exercises live HTTP and RPC services.
* Lint Protobuf and compare descriptors under `FILE` compatibility, checking RPC and event histories separately. First schema sets the baseline; removing the last supported schema requires an explicit retirement decision.
* Keep [stored job](jobs/) and [event](events/) readers while any DB, broker or recovery procedure can present them; run [retained history](messaging/README.md) on disposable infrastructure.

Products must verify their own callers, saved work and rollback window; repository checks cannot authorize rollback or identify deployed binaries.
