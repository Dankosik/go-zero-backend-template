# Call Rates and Catalog

[Quotes](quotes/internal/handler/quotehandler.go) calls one peer (free quotes stay local; paid quotes need a tier rate); [Calculations](calculations/cmd/calculations/main.go) runs concurrent reads with distinct missing-price rules.

## Run locally

Start all four from repo root (loopback YAML defaults; `-f` overrides; keep targets in [`calculations.yaml`](calculations/etc/calculations.yaml) and [`quotes.yaml`](quotes/etc/quotes.yaml) aligned):

```sh
go run ./examples/rpc/rates/cmd/rates
go run ./examples/rpc/catalog/cmd/catalog
go run ./examples/rpc/calculations/cmd/calculations
go run ./examples/rpc/quotes/cmd/quotes
```

```sh
curl -i -H 'Content-Type: application/json' --data '{"source":"remote","tier":"priority","amount_cents":12345}' http://127.0.0.1:8080/v1/quotes
for r in final preview; do
  curl -i -H 'Content-Type: application/json' --data '{"tier":"priority","product_id":"00000000-0000-4000-8000-000000000001"}' "http://127.0.0.1:8091/$r"
done
curl -i http://127.0.0.1:8091/readyz
```

All three return rate `250` bps and fee `308` minor units. Stop Catalog, then Rates:

| Unavailable | `/readyz` | `POST /final` | `POST /preview` |
| --- | --- | --- | --- |
| Catalog | `200` | `503` | `200` `{"rate_bps":250,"missing":"catalog"}` |
| Rates | `503` | `503` | `503` |

[`Preview`](calculations/internal/logic/calculation.go) caps Catalog at `120 ms` (partial reply on timeout); unknown product -> `404`, mismatched reply -> `502`. The [handler](calculations/cmd/calculations/main.go) reserves response time; [`clients`](calculations/cmd/calculations/clients.go) share connections and close after drain.

## Take the caller

* **Monolith:** pass two functions to [`calculator`](calculations/internal/logic/calculation.go).
* **RPC copy (`just tools` for `buf`, `rg`, `sd`, `yq`; [copy workflow](../../docs/development/README.md#use-a-pattern-in-a-product), [shared rules](../README.md#shared-rules-for-all-examples)):** copy `LICENSE`, `go.mod`, `go.sum`, `examples/rpc/{api,buf.gen.yaml,calculations}`, `internal/platform/{endpoint,runtime,peer,web}`; rename module (`example.org/pricing`), rewrite `*.go`/`*.proto` and `buf.gen.yaml` (`plugins[].opt` -> `module=example.org/pricing/examples/rpc`), `gofmt -w`, run `buf generate examples/rpc/api/proto --template examples/rpc/buf.gen.yaml --output examples/rpc`, tidy, build `./examples/rpc/calculations/cmd/calculations`, run `GOFLAGS=-race go test -count=1 ./examples/rpc/calculations/...`. Product owns prices, rounding, fallbacks, callers, and budgets.

## Verify

Run `just generate` after editing [`quotes.api`](quotes/quotes.api) or `.proto` contracts (keep handlers/logic handwritten), then:

```sh
GOFLAGS=-race go test -count=1 ./examples/rpc/...
```

[`access/server.go`](access/server.go) separates mTLS and grants: `RequiresUser` reports `NOT_SERVING` until delegated-token keys work; `ServiceOnly` needs only peer identity; health checks use peer identity in both (keep test certs out of deployments).

| Test | File | Coverage |
| --- | --- | --- |
| `TestDirectCalculation` | [calculation_test.go](calculations/internal/logic/calculation_test.go) | In-process calculation, zero network deps. |
| `TestCalculations` | [process_test.go](calculations/cmd/calculations/process_test.go) | Loopback peers, bad replies, outages, recovery, cancel, drain. |
| `TestRatesReadinessTracksRequiredKeys`, `TestServiceAccess` | [server_test.go](integration/server_test.go) | Disposable mTLS certs, refusals, `RequiresUser` vs `ServiceOnly`. |
