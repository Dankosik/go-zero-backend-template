package smoke_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

type smokePost struct {
	path   string
	body   string
	media  string
	status int
	want   string
}

type smokeDependency struct {
	ready  int
	outage []smokePost
}

func runSmokeHTTP(t *testing.T, healthy []smokePost, deps map[string]smokeDependency) {
	t.Helper()
	var peers map[string]string
	if json.Unmarshal([]byte(os.Getenv("SMOKE_PEERS")), &peers) != nil || peers == nil {
		t.Fatal("expected a map of smoke peer addresses")
	}
	if len(deps) != len(peers) || len(healthy) == 0 {
		t.Fatal("expected healthy operations and one policy per planned peer")
	}
	for id := range deps {
		if peers[id] == "" {
			t.Fatalf("missing address for %s", id)
		}
	}
	addr := os.Getenv("SMOKE_ADDR")
	if addr == "" {
		t.Fatal("missing SMOKE_ADDR")
	}
	switch os.Getenv("SMOKE_MODE") {
	case "healthy":
		checkReadiness(t, addr, http.StatusOK)
	case "outage":
		dep := deps[os.Getenv("SMOKE_OUTAGE")]
		if len(dep.outage) == 0 || (dep.ready != http.StatusOK && dep.ready != http.StatusServiceUnavailable) {
			t.Fatal("expected a known outage, readiness status and operations")
		}
		checkReadiness(t, addr, dep.ready)
		healthy = dep.outage
	default:
		t.Fatal("expected healthy or outage")
	}
	for _, p := range healthy {
		checkResult(t, sendSmokePost(t.Context(), addr, p), p.status, p.want)
	}
}

func checkReadiness(t *testing.T, addr string, status int) {
	t.Helper()
	want := ""
	if status == http.StatusServiceUnavailable {
		want = "unavailable"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	checkResult(t, probe.WaitReady(ctx, "http://"+addr, status, 65536), status, want)
	checkResult(t, probe.Get(t.Context(), "http://"+addr+"/livez", 65536), http.StatusOK, "")
}

func sendSmokePost(ctx context.Context, addr string, p smokePost) probe.HTTPResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+p.path, strings.NewReader(p.body))
	if err != nil {
		return probe.HTTPResult{Err: err}
	}
	req.Header.Set("Content-Type", cmp.Or(p.media, "application/json"))
	probe.Mark(req)
	return probe.Send(req, 65536)
}

func checkResult(t *testing.T, r probe.HTTPResult, status int, want string) {
	t.Helper()
	if r.Err != nil || r.Status != status {
		t.Fatalf("want HTTP %d, got %d (%T)", status, r.Status, r.Err)
	}
	if status == http.StatusOK {
		if want == "" {
			return
		}
		expected := jsontext.Value(want)
		if r.Media != "application/json" || r.Body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.Body, expected) {
			t.Fatal("unexpected success media type or business response")
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Title  string `json:"title"`
		Status int    `json:"status"`
	}
	if r.Media != "application/problem+json" || json.Unmarshal(r.Body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Code != want || problem.Status != status || problem.Title == "" || strings.Contains(problem.Title, "127.0.0.1") {
		t.Fatalf("expected public problem %q", want)
	}
}

func TestSmoke(t *testing.T) {
	const path = "/v1/double"
	runSmokeHTTP(t, []smokePost{
		{path: path, body: `{"value":5}`, status: 200, want: `{"result":10}`},
		{path: path, body: `{"value":0}`, status: 200, want: `{"result":0}`},
		{path: path, body: `{"value":-7}`, status: 200, want: `{"result":-14}`},
		{path: path, body: `{"value":2,"value":3}`, status: 400, want: "invalid_request"},
		{path: path, body: `{"value":2,"extra":"` + probe.Marker + `"}`, status: 400, want: "invalid_request"},
		{path: path, body: `{"value":2}` + strings.Repeat(" ", 4096), status: 413, want: "too_large"},
		{path: path, body: `{"value":2}`, media: "text/plain", status: 415, want: "unsupported_media_type"},
	}, nil)
}

func TestQuotes(t *testing.T) {
	const path = "/v1/quotes"
	const remote = `{"source":"remote","tier":"priority","amount_cents":12345}`
	runSmokeHTTP(t, []smokePost{
		{path: path, body: remote, status: 200, want: `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`},
		{path: path, body: `{"source":"remote","tier":"unknown","amount_cents":12345}`, status: 400, want: "invalid_request"},
	}, map[string]smokeDependency{
		"rates": {
			ready: 503,
			outage: []smokePost{
				{path: path, body: remote, status: 503, want: "unavailable"},
				{path: path, body: `{"source":"local","tier":"free","amount_cents":12345}`, status: 200, want: `{"source":"local","tier":"free","amount_cents":12345,"rate_bps":0,"fee_cents":0}`},
			},
		},
	})
}
