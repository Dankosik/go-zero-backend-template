#!/usr/bin/env bash
set -euo pipefail

scratch=$(mktemp -d)
containers=()
cleanup() {
  local cid
  for cid in "${containers[@]}"; do
    if [[ -n "$cid" ]]; then
      docker rm -f "$cid" >/dev/null 2>&1 || true
    fi
  done
  rm -r "$scratch"
}
trap cleanup EXIT

check_image() {
  local image="$1"
  local user entrypoint cmd
  user=$(docker image inspect -f '{{.Config.User}}' "$image")
  [[ "$user" == 65532:65532 ]]
  entrypoint=$(docker image inspect -f '{{json .Config.Entrypoint}}' "$image")
  [[ "$entrypoint" == '["/app"]' ]]
  cmd=$(docker image inspect -f '{{json .Config.Cmd}}' "$image")
  [[ "$cmd" == null ]]
}

stop_clean() {
  local cid="$1"
  local state
  docker stop --signal SIGTERM --timeout 8 "$cid" >/dev/null
  state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$cid")
  [[ "$state" == 'exited 0 false' ]]
}

options=(--read-only --cap-drop=ALL --security-opt=no-new-privileges)

# 1. Default build (Standalone)
docker build --iidfile "$scratch/standalone.id" -f build/Dockerfile .
standalone_image=$(<"$scratch/standalone.id")
check_image "$standalone_image"
arch=$(docker image inspect -f '{{.Architecture}}' "$standalone_image")
GOWORK=off GOENV=off GOFLAGS="" GOTOOLCHAIN=local GOOS=linux GOARCH="$arch" CGO_ENABLED=0 \
  go test -c -o "$scratch/probe" ./tests/fixtures/probe/testdata/standalone

app=$(docker run -d "${options[@]}" --network none \
  --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" \
  "$standalone_image" -f /config/service.yaml)
containers+=("$app")
docker run --rm "${options[@]}" --network "container:$app" \
  --mount "type=bind,src=$scratch/probe,dst=/probe,readonly" \
  -e SMOKE_ADDR=127.0.0.1:8082 -e SMOKE_MODE=healthy -e 'SMOKE_PEERS={}' \
  --entrypoint /probe "$standalone_image" -test.timeout=30s -test.v | tee "$scratch/probe.log"
grep -q '^--- PASS: TestSmoke (' "$scratch/probe.log"
if grep -q -- '--- SKIP:' "$scratch/probe.log"; then exit 1; fi
stop_clean "$app"
logs=$(docker logs "$app" 2>&1)
[[ "$logs" != *smoke-sensitive-probe* ]]

# 2. Representative one-shot migrator (no default -f CMD passed against its CLI contract)
docker build --iidfile "$scratch/migrate.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/invitations/cmd/migrate .
migrate_image=$(<"$scratch/migrate.id")
check_image "$migrate_image"
plan=$(docker run --rm "${options[@]}" --network none "$migrate_image" --plan)
[[ "$plan" == '{"roles":["app"]}' ]]
docker run --rm -i "${options[@]}" --network none "$migrate_image" --check <examples/invitations/migrations/00001_invitation.sql
migrate_rc=0
migrate_err=$(docker run --rm "${options[@]}" --network none "$migrate_image" 2>&1) || migrate_rc=$?
[[ "$migrate_rc" -eq 1 && "$migrate_err" == postgres_config ]]

# 3. Representative RPC pair (Quotes calling Rates over gRPC in isolated loopback namespace)
docker build --iidfile "$scratch/rates.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/rpc/rates/cmd/rates .
rates_image=$(<"$scratch/rates.id")
check_image "$rates_image"

docker build --iidfile "$scratch/quotes.id" -f build/Dockerfile \
  --build-arg TARGET=./examples/rpc/quotes/cmd/quotes .
quotes_image=$(<"$scratch/quotes.id")
check_image "$quotes_image"

cat >"$scratch/rpc_probe.go" <<'EOF'
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func must(cond bool, msg string) {
	if !cond {
		fmt.Fprintln(os.Stderr, msg)
		os.Exit(1)
	}
}

func get(c *http.Client, url string) (int, []byte) {
	resp, err := c.Get(url)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

func post(c *http.Client, url, payload string) (int, string, []byte) {
	resp, err := c.Post(url, "application/json", strings.NewReader(payload))
	must(err == nil, fmt.Sprintf("post %s: %v", url, err))
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	must(err == nil, fmt.Sprintf("read %s: %v", url, err))
	return resp.StatusCode, resp.Header.Get("Content-Type"), body
}

func waitReady(c *http.Client, url string, want int) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, _ := get(c, url); st == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Fprintf(os.Stderr, "timed out waiting for %s status %d\n", url, want)
	os.Exit(1)
}

func checkProblem(status int, ct string, body []byte, wantStatus int, wantCode string) {
	must(status == wantStatus, fmt.Sprintf("want status %d, got %d (%s)", wantStatus, status, body))
	must(strings.HasPrefix(ct, "application/problem+json"), fmt.Sprintf("unexpected media type %q", ct))
	var p struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
	}
	must(json.Unmarshal(body, &p) == nil && p.Code == wantCode && p.Status == wantStatus,
		fmt.Sprintf("want problem %q/%d, got %s", wantCode, wantStatus, body))
}

func main() {
	base := "http://127.0.0.1:8080"
	client := &http.Client{Timeout: 3 * time.Second}
	switch os.Getenv("RPC_MODE") {
	case "peer-down":
		waitReady(client, base+"/readyz", http.StatusServiceUnavailable)
		st, _ := get(client, base+"/livez")
		must(st == http.StatusOK, fmt.Sprintf("want /livez 200, got %d", st))
		st, ct, body := post(client, base+"/v1/quotes", `{"source":"remote","tier":"priority","amount_cents":12345}`)
		checkProblem(st, ct, body, http.StatusServiceUnavailable, "unavailable")
		st, _, body = post(client, base+"/v1/quotes", `{"source":"local","tier":"free","amount_cents":12345}`)
		must(st == http.StatusOK, fmt.Sprintf("local free quote status %d: %s", st, body))
	case "healthy":
		waitReady(client, base+"/readyz", http.StatusOK)
		st, _ := get(client, base+"/livez")
		must(st == http.StatusOK, fmt.Sprintf("want /livez 200, got %d", st))
		st, ct, remoteBody := post(client, base+"/v1/quotes", `{"source":"remote","tier":"priority","amount_cents":12345}`)
		must(st == http.StatusOK && strings.HasPrefix(ct, "application/json"), fmt.Sprintf("remote quote %d %q %s", st, ct, remoteBody))
		var resp struct {
			Source      string `json:"source"`
			Tier        string `json:"tier"`
			AmountCents int64  `json:"amount_cents"`
			RateBPS     int64  `json:"rate_bps"`
			FeeCents    int64  `json:"fee_cents"`
		}
		must(json.Unmarshal(remoteBody, &resp) == nil, fmt.Sprintf("decode quote: %s", remoteBody))
		must(resp.Source == "remote" && resp.Tier == "priority" && resp.AmountCents == 12345 && resp.RateBPS == 250 && resp.FeeCents == 308,
			fmt.Sprintf("unexpected quote response: %+v", resp))
		st, ct, body := post(client, base+"/v1/quotes", `{"source":"remote","tier":"unknown","amount_cents":12345}`)
		checkProblem(st, ct, body, http.StatusBadRequest, "invalid_request")
		fmt.Printf("RPC SMOKE PASS: %s\n", strings.TrimSpace(string(remoteBody)))
	default:
		must(false, "expected RPC_MODE=healthy or peer-down")
	}
}
EOF
GOWORK=off GOENV=off GOFLAGS="" GOTOOLCHAIN=local GOOS=linux GOARCH="$arch" CGO_ENABLED=0 \
  go build -o "$scratch/rpc-probe" "$scratch/rpc_probe.go"

quotes=$(docker run -d "${options[@]}" --network none \
  --mount "type=bind,src=$PWD/examples/rpc/quotes/etc/quotes.yaml,dst=/config/quotes.yaml,readonly" \
  "$quotes_image" -f /config/quotes.yaml)
containers+=("$quotes")

docker run --rm "${options[@]}" --network "container:$quotes" \
  --mount "type=bind,src=$scratch/rpc-probe,dst=/probe,readonly" \
  -e RPC_MODE=peer-down --entrypoint /probe "$quotes_image"

rates=$(docker run -d "${options[@]}" --network "container:$quotes" \
  --mount "type=bind,src=$PWD/examples/rpc/rates/etc/rates.yaml,dst=/config/rates.yaml,readonly" \
  "$rates_image" -f /config/rates.yaml)
containers+=("$rates")

docker run --rm "${options[@]}" --network "container:$quotes" \
  --mount "type=bind,src=$scratch/rpc-probe,dst=/probe,readonly" \
  -e RPC_MODE=healthy --entrypoint /probe "$quotes_image"

stop_clean "$rates"

docker run --rm "${options[@]}" --network "container:$quotes" \
  --mount "type=bind,src=$scratch/rpc-probe,dst=/probe,readonly" \
  -e RPC_MODE=peer-down --entrypoint /probe "$quotes_image"

stop_clean "$quotes"
printf 'SMOKE IMAGES: standalone=%s migrate=%s rates=%s quotes=%s\n' \
  "$standalone_image" "$migrate_image" "$rates_image" "$quotes_image"
