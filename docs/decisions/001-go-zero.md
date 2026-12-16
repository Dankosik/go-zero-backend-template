# ADR 001 — Build on go-zero

**Status — accepted direction.** The template maintainers own framework selection and integration defaults.

## Context

The team wants to ship business features without maintaining a private implementation of the common service framework. It accepts go-zero conventions and wants to invest in working system-design patterns, repository layout, automated checks and operational examples.

## Decision

Use go-zero REST, zrpc, conf, logx, service context, framework lifecycle, middleware and resilience mechanisms when they meet the required contract. Use pinned goctl generation with small reviewed overrides. Adopt framework-native conventions for new APIs. Preserve existing behavior when a reference operation promises it. See the [ownership matrix](../architecture/README.md).

First configure built-in behavior. Next use a supported extension. Write a narrow adapter only for an observable gap. Retain the smallest failing test that explains why the adapter exists. A wrapper that merely renames a framework method adds no value.

## Alternatives and consequences

* Keeping the earlier custom HTTP and bootstrap stack would preserve strict behavior immediately, but the team would maintain overlapping framework features.
* Kratos offers a comparable service framework. Encore offers a broader application toolchain. Neither removes the need to own atomic publication, consumer recovery, generated project updates and end-to-end testing.
* Huma is attractive for Go-first OpenAPI. A second default HTTP framework introduces competing route, error and generation conventions.

The [earlier comparison](evidence.md) favored independent libraries primarily to preserve the existing template. The decision here gives more weight to reducing long-term framework duplication in a new project. Keep the compatibility tests. Avoid default request dumps and route-wide rejection of operations that can still complete locally.

Review the choice if maintaining goctl overrides or replacing default middleware routinely requires more code than it removes. Compare at the same behavioral boundary. Track the framework, generator and specialist integrations independently.

[Framework](https://github.com/zeromicro/go-zero) · [Project generation](https://go-zero.dev/getting-started/project-creation/) · [Template customization](https://go-zero.dev/reference/cli-guide/template/)
