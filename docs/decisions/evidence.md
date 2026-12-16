# Evidence carried forward

[Decision index](README.md) · [Verification required here](../../tests/README.md)

These are observations from the earlier Go template study, before this repository was created. They explain design constraints. They are not CI results for this project. The fixtures and logs were kept outside this repository.

## HTTP and replay

The reference was the [earlier template](https://github.com/Dankosik/go-backend-template/tree/062751a95e456bb9162ee07db9517a3b5539201c) during development at `826bc0f`. An isolated Go 1.27.5 comparison reused ten Quotes transport checks. The original handler matched all ten. Huma 2.41.0 matched eight statuses and two complete checks. go-zero 1.11.0 matched four statuses and zero complete checks. Both tailored fixtures matched all ten.

The suite required an exact media type, which rejected even a successful response with a charset parameter. More importantly, the [go-zero parser](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/httpx/requests.go) in that fixture accepted duplicate keys, unknown fields and a second JSON document. The tailored fixtures did not prove full compatibility with Orders. Use a strict write profile when the public contract needs it.

After a burst of synthetic failures, one run of the [default middleware](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) admitted two of 32 follow-ups after the handler switched to success. Disabling the breaker admitted all 32. The counts are probabilistic. No real order database participated. The key lesson is to preserve a local replay path when an external dependency has failed. Default failure logs also captured synthetic request markers. Verify redaction through the actual framework chain.

## Delivery and cache

Separate Docker probes used PostgreSQL 18.7, NATS Server 2.15.3, pgx 5.13.0, nats.go 1.56.0, River 0.51.2 and Watermill 1.5.3 with SQL 4.1.5 and NATS 2.2.0 adapters. Both publication paths rolled back with the business write. Both retried after an injected failure following a confirmed publish. A shared consumer test applied one local effect despite rollback, missed ACK and republication beyond the broker window.

An earlier open transaction with an assigned ID prevented the [Watermill PostgreSQL reader](https://github.com/ThreeDotsLabs/watermill-sql/blob/v4.1.5/pkg/sql/schema_adapter_postgresql.go) from selecting the newer row until release. River completed the job while the earlier transaction remained open. This comparison illustrates an ordering trade-off. It provides no throughput ranking.

The probes used a single disposable database with separate transactions and a single broker. They omitted a real process kill, broker failover, separate role isolation and production retention. A successful retry is insufficient to establish indefinite delivery or exactly-once behavior across external systems.

Both go-redis 9.24.1 and Rueidis 1.0.80 distinguished misses, hits and timed-out reads and recovered after a paused Redis 8.12.2 server resumed. The [go-zero 1.11.0 standalone Redis adapter](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/stores/redis/redisclientmanager.go) requires special review for retry and TLS behavior. Prefer a verified direct client if the resolved adapter cannot meet the contract.

## What to repeat

Pin versions in this repository when implementing each module. Rerun the relevant product checks against the actual generated code, mounted framework middleware, images and deployment roles. Never promote historical version numbers to current tool pins without reviewing compatibility.
