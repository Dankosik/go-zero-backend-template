# Take two clients into a product

[Operation and failure policy](../../../../../docs/architecture/service-clients/README.md) · [Local evidence](../../../../foundation.md#named-service-clients) · [Product ownership](../../../../../docs/development/README.md#use-a-pattern-in-a-product)

The [caller](services/calculations/cmd/calculations) and the [Catalog responder](services/catalog/cmd/catalog) live here to use the Messaging fixture's existing internal binding. They require no database or broker. The template's service inventory excludes them. The [calculation](services/calculations/internal/logic/calculation.go) takes two Go functions and can also run inside a monolith.

Run these commands from the template root with the [pinned tools](../../../../../docs/development/README.md#set-up-the-tools). Use Bash. The examples below use `rg`, `sd` and `yq` for one-time source edits. Use the same module path in Go imports, Protobuf packages and the Buf template.

```sh
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOFLAGS=''
fixture=tests/adoption/testdata/messaging
GOFLAGS=-race go test -count=1 -tags foundation "./$fixture/clients/services/calculations/..."
```

## Own just the caller

Take only the required application and platform sources. Keep the two contracts and the tests. Install the pinned plugins with `just tools` before copying them, or use the same versions from the product's toolchain.

```sh
product=$(mktemp -d)
mkdir -p "$product/api/proto/catalog/v1" "$product/services/calculations" "$product/bin"
cp LICENSE go.mod go.sum buf.gen.yaml "$product/"
cp -R api/proto/rates "$product/api/proto/"
cp "$fixture/api/proto/catalog/v1/catalog.proto" "$product/api/proto/catalog/v1/"
cp -R "$fixture/clients/services/calculations/"{cmd,etc,internal} "$product/services/calculations/"
for name in endpoint local peer web; do
  mkdir -p "$product/internal/platform/$name"
  for file in internal/platform/"$name"/*.go; do
    case "$file" in *_test.go) continue ;; esac
    cp "$file" "$product/internal/platform/$name/"
  done
done
cp .tools/bin/protoc-gen-go .tools/bin/protoc-gen-go-grpc "$product/bin/"
cd "$product"
export PATH="$PWD/bin:$PATH"
go mod edit -module=example.org/pricing
sd 'example.com/backend(/tests/adoption/testdata/messaging(/clients)?)?/' 'example.org/pricing/' \
  $(rg --files services internal api -g '*.go' -g '*.proto')
yq -i '(.plugins[].opt) = "module=example.org/pricing"' buf.gen.yaml
gofmt -w services internal
```

Disconnect the template now. Run the following in the new module. The test starts its own loopback providers, changes their replies and exercises cancellation and shutdown. Its child executable inherits race instrumentation. The direct calculation test also checks the operation's Go dependency graph.

```sh
buf generate api/proto
go mod tidy
go mod verify
go list -m -json all | jq -se 'all(.[]; .Replace == null)'
go vet -tags foundation ./...
go build -o bin/calculations ./services/calculations/cmd/calculations
GOFLAGS=-race go test -count=1 -tags foundation ./services/calculations/...
```

Save the original binary, settings and expected responses. For a presentation change, replace the missing field value `catalog` with `offer` in the calculation. Check that the existing assertion fails. Change the expected partial result in the logic, handler and process tests. Leave the peer transport and bindings alone. Move `internal/gen` outside the module, run `buf generate api/proto` and compare the two trees with `diff -r`. Repeat from missing outputs. Rebuild and rerun the tests above.

## Check the three images

Use a **separate disposable clone** with the repository's [image prerequisites](../../../../../docs/operations/release.md#select-the-scope). Keep the original module name in this exercise. Run from that clone's root. Generate only the product RPC module because the Messaging test module still contains the original Catalog contract.

```sh
fixture=tests/adoption/testdata/messaging
cp -R "$fixture/clients/services/." services/
mkdir -p api/proto/catalog/v1
cp "$fixture/api/proto/catalog/v1/catalog.proto" api/proto/catalog/v1/
sd '/tests/adoption/testdata/messaging/(clients/)?' '/' \
  $(rg --files services/calculations services/catalog -g '*.go') api/proto/catalog/v1/catalog.proto
gofmt -w services/calculations services/catalog
export PATH="$PWD/.tools/bin:$PATH" GOWORK=off
buf generate api/proto --config '{"version":"v2","modules":[{"path":"api/proto"}]}'
git add services/calculations services/catalog api/proto/catalog internal/gen/catalogv1
git commit -m 'Assemble disposable two-client group'
just list-targets --json
go run ./dev/repo boundaries
just build calculations
just smoke calculations
just up calculations
just probe calculations
just down calculations/calculations
just verify-images calculations/calculations
```

Expect only Calculations, Catalog and Rates in the selected image plan. Inspect `out/reports/images/calculations/calculations/smoke.json` for both providers. Check each receipt against that provider's own configuration and image. If startup is interrupted, follow [group recovery](../../../../../deploy/README.md#recovery).

## Operate the example

For manual loopback checks run `just run rates`, `just run catalog` and `just run calculations` in separate terminals in the disposable clone. The image group has no published ports. The [caller settings](services/calculations/etc/calculations.yaml) bind HTTP on 8091, Rates on 8081 and Catalog on 8090. Both clients have a 400 ms cap. The preview limits Catalog to 120 ms.

```sh
for route in final preview; do
  curl -i -H 'Content-Type: application/json' \
    --data '{"tier":"priority","product_id":"00000000-0000-4000-8000-000000000001"}' \
    "http://127.0.0.1:8091/$route"
done
```

Expect amount 12,345, rate 250 and fee 308. Stop Catalog. Readiness stays 200. Final returns 503 and preview contains only rate and the missing field. Restore Catalog and retry both. Stop Rates. Readiness drops to 503 and both operations refuse. Restore Rates, verify both operations and send TERM to the caller. During drain readiness withdraws while admitted calls finish. Restore compatible binaries and their exact settings together on reversal.

Keep this plaintext profile isolated. For a network deployment follow the [workload trust and address contract](../../../../../docs/architecture/service-clients/README.md#address-changes-and-service-identity). Issue credentials for each side, mount the CA bundle and workload key pair, and configure the expected service DNS name separately from routing. Roll with overlapping roots, validate new connections in both directions, drain old instances and retire old trust only after rollback is safe. Infrastructure owns routing, rotation and deployment evidence.
