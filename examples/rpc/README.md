# Call Rates and Catalog

Use [Quotes](quotes/internal/handler/quotehandler.go) for a single peer. Free quotes stay local. A paid quote needs a rate for the requested tier. Use [Calculations](calculations/cmd/calculations/main.go) when a request needs concurrent reads and the two operations have different rules for a missing price.

## Run locally

From the repository root, start each command in its own terminal. The YAML files select plaintext loopback addresses. Use `-f` to supply a different settings file. Match each target in [Calculations](calculations/etc/calculations.yaml) and [Quotes](quotes/etc/quotes.yaml) to its provider's listener.

```sh
go run ./examples/rpc/rates/cmd/rates
go run ./examples/rpc/catalog/cmd/catalog
go run ./examples/rpc/calculations/cmd/calculations
go run ./examples/rpc/quotes/cmd/quotes
```

```sh
curl -i -H 'Content-Type: application/json' \
  --data '{"source":"remote","tier":"priority","amount_cents":12345}' \
  http://127.0.0.1:8080/v1/quotes
for route in final preview; do
  curl -i -H 'Content-Type: application/json' \
    --data '{"tier":"priority","product_id":"00000000-0000-4000-8000-000000000001"}' \
    "http://127.0.0.1:8091/$route"
done
curl -i http://127.0.0.1:8091/readyz
```

All three operations should return a rate of 250 basis points and a fee of 308 minor units. Stop Catalog, repeat the requests, restart it and then try the same with Rates.

| Dependency unavailable | Calculations readiness | Final | Preview |
| --- | --- | --- | --- |
| Catalog | 200 | 503 | 200 with `{"rate_bps":250,"missing":"catalog"}` |
| Rates | 503 | 503 | 503 |

[Preview](calculations/internal/logic/calculation.go) limits the Catalog lookup to 120 ms and also accepts a partial result on a Catalog timeout. An unknown product returns 404. A mismatched reply returns 502. The [HTTP handler](calculations/cmd/calculations/main.go) reserves time to finish the response. The [clients](calculations/cmd/calculations/clients.go) share connections across requests and close them after drain.

## Take the caller

For a monolith, supply two functions to the [calculator](calculations/internal/logic/calculation.go). The [direct test](calculations/internal/logic/calculation_test.go) checks the result and absence of network dependencies. For RPC, take the caller, [contracts](api/proto), [Buf configuration](buf.gen.yaml) and the platform packages below. The product owns the price source, rounding, fallback rules, allowed callers and deadline budgets.

Run `just tools` at the repository root first. This Bash example uses Buf, `rg`, `sd` and `yq` to build an independent caller. The [process test](calculations/cmd/calculations/process_test.go) starts loopback peers and checks malformed replies, outages, recovery, cancellation and shutdown.

```sh
set -e
export PATH="$PWD/.tools/bin:$PATH"
product=$(mktemp -d)
mkdir -p "$product/examples/rpc" "$product/internal/platform"
cp LICENSE go.mod go.sum "$product/"
cp -R examples/rpc/{api,buf.gen.yaml,calculations} "$product/examples/rpc/"
for pkg in endpoint runtime peer web; do
  mkdir "$product/internal/platform/$pkg"
  for file in internal/platform/"$pkg"/*.go; do
    case "$file" in *_test.go) continue ;; esac
    cp "$file" "$product/internal/platform/$pkg/"
  done
done
cd "$product"
export GOWORK=off
go mod edit -module=example.org/pricing
sd -F 'example.com/backend/' 'example.org/pricing/' $(rg --files -g '*.go' -g '*.proto')
yq -i '(.plugins[].opt) = "module=example.org/pricing/examples/rpc"' examples/rpc/buf.gen.yaml
gofmt -w examples internal
buf generate examples/rpc/api/proto --template examples/rpc/buf.gen.yaml --output examples/rpc
go mod tidy
go build -o calculations ./examples/rpc/calculations/cmd/calculations
GOFLAGS=-race go test -count=1 ./examples/rpc/calculations/...
```

## Verify the example

From the template root run `just generate` after changing the [Quotes API](quotes/quotes.api) or either Protobuf contract. This regenerates routes, HTTP types, Rates dispatch and shared bindings. Keep the handwritten handlers, logic and assembly under service ownership.

```sh
GOFLAGS=-race go test -count=1 ./examples/rpc/...
```

The [method access example](access/server.go) demonstrates mutual TLS and service-specific grants separately. The [loopback test](integration/server_test.go) supplies disposable certificates and verifies refusals. When `GetRate` requires a user, the service reports `NOT_SERVING` until it has usable keys for verifying delegated tokens. A `ServiceOnly` method needs only the authorized peer identity. The health check itself uses the peer identity in both profiles. Keep those test identities out of a deployment.
