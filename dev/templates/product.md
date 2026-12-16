# Local Go services

This checkout stands alone. The root module uses Go 1.27.5. Run `go build ./...` and `go test -count=1 ./...` from the root with committed generated files. No running infrastructure is required.

## Start a pair

After reviewing mise.toml, run `mise trust`, `mise install` and activate mise in the shell or prefix each Just invocation with `mise exec --`.

```sh
just tools
just verify-tools
just add-service maths rpc
just add-service calc api --rpc-client=maths
just check
just run maths
```

In another terminal run `just run calc`. While both run, try the following.

```sh
curl -i http://127.0.0.1:8080/readyz
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8080/v1/double
```

Expect HTTP 200 with `{"result":10}`. Stop with Ctrl-C. The API returns 503 when the required peer is down. Its `/livez` stays healthy. For an independent API run `just add-service solo api` and `just run solo`. It also defaults to port 8080. Edit `services/solo/etc/solo.yaml` before running both. For disposable periodic work use `just add-service pulse worker` and `just run pulse`. It logs ticks and provides no durable delivery.

## Add a feature

Choose a lowercase service name beginning with a letter, using at most 31 letters and digits. Select an existing RPC peer when creating an API. The generator injects one typed client. For a customized peer implement the business call explicitly in the new service. Service and protobuf package names are fixed at creation.

Edit the appropriate file under `api/http` or `api/proto`. Start with a static JSON POST or unary method. Add this inside the service in `api/http/solo.api`.

```text
@handler Repeat
post /v1/repeat (DoubleRequest) returns (DoubleResponse)
```

Run `just generate`. Review the contract diff and implement the new operation in `services/solo/internal/logic/repeatlogic.go`. Return an explicit response. Check required pointer fields before use. Add tests beside the code, then run `just fmt` and `just foundation`. For RPC evolution keep old fields, add optional fields or methods and review compatibility with `buf breaking --against '.git#branch=YOUR_BASE'` after committing a baseline.

Handlers translate input and public problems. Check authorization before reading a protected body. Keep domain decisions independent of the framework. ServiceContext owns selected connections and supplies dependencies. Do not edit generated routes, HTTP types, RPC servers or shared bindings. The generator preserves existing handlers, logic, configuration, commands and service contexts. Review removed operations and reconcile edited signatures manually. Commit service.profile with each generation. Use a single writer. On conflict restore the last generated version from Git and apply the change to the contract instead. Restore the last clean commit on interrupted publication. Review .foundation.json before adopting future template changes.

## Limits

Local loopback only. No identity or remote trust. Public operations take one uncompressed UTF-8 JSON object within MaxBytes. Errors use application/problem+json. RPC and HTTP handlers must cooperate with cancellation. Use `-f` with a different YAML file when running binaries directly. The root module, mise.toml, Just recipes and generator checks pin the build inputs. Keep product credentials outside source control.
