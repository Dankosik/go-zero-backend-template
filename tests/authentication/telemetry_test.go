//go:build integration

package authentication_test

import (
	"encoding/json/v2"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/oidc"
)

func testBrowserTelemetryDistinguishesDenialOutageRecoveryAndFailedRevocation(t *testing.T) {
	f := setup(t)
	spans := oteltest.RecordSpans(t)
	metricReader := oteltest.RecordMetrics(t)
	logs := safelogtest.CaptureRaw(t)

	var observed strings.Builder
	checkError := func(r *http.Request, status int) {
		t.Helper()
		w := expect(t, f.api, r, status)
		fmt.Fprint(&observed, w.Header(), w.Body.String())
	}
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "sid-canary")
	w := expect(t, f.api, get(callback, binding), 303)
	fmt.Fprint(&observed, w.Header().Get("Location"), w.Body.String())
	c := cookie(t, w, http.SameSiteStrictMode)
	pair := f.idp.Latest()
	token := csrf(t, f.api, c)
	r := get(session, c)
	r.Header.Set("Authorization", "Bearer "+pair.Access)
	checkError(r, 401)
	checkError(post(confirm, c, "csrf-canary", `{"value":"body-canary"}`), 403)
	logoutToken := f.idp.SignLogout(t, map[string]any{"nonce": "nonce-canary", "jti": "jti-canary"})
	checkError(notice(logoutToken), 400)
	f.idp.Down(true)
	f.idp.Advance(2 * time.Minute)
	checkError(get(session, c), 503)
	f.idp.Down(false)
	f.idp.Advance(time.Second)
	csrf(t, f.api, c)
	f.idp.Down(true)
	expect(t, f.api, post(logout, c, "", ""), 204)
	observed.WriteString(logs.String())
	var logged, traced []authEvent
	for line := range strings.Lines(logs.String()) {
		var entry struct {
			Content string `json:"content"`
			Action  string `json:"action"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil {
			t.Fatal("invalid structured log entry")
		}
		if entry.Content == "browser authentication" {
			logged = append(logged, authEvent{Action: entry.Action, Outcome: entry.Outcome})
		}
	}
	for _, s := range spans.Ended() {
		fmt.Fprint(&observed, s.Name(), s.Attributes(), s.Status(), s.Events(), s.Links())
		for _, e := range s.Events() {
			if e.Name != "browser authentication" {
				continue
			}
			fields := map[string]string{}
			for _, attr := range e.Attributes {
				fields[string(attr.Key)] = attr.Value.AsString()
			}
			traced = append(traced, authEvent{Action: fields["action"], Outcome: fields["outcome"]})
		}
	}
	collected := oteltest.CollectMetrics(t, metricReader)
	httpMetrics := map[string]int64{}
	for _, dp := range oteltest.IntSumPoints(t, collected, "http_server_requests_total") {
		var route, status, errType string
		for _, attr := range dp.Attributes.ToSlice() {
			fmt.Fprintf(&observed, "%s=%s ", attr.Key, attr.Value.String())
			switch attr.Key {
			case "http.route":
				route = attr.Value.AsString()
			case "http.response.status_code":
				status = strconv.FormatInt(attr.Value.AsInt64(), 10)
			case "error.type":
				errType = attr.Value.AsString()
			}
		}
		httpMetrics[route+"|"+status+"|"+errType] += dp.Value
	}
	for _, wantMetric := range []string{
		session + "|401|unauthorized",
		confirm + "|403|forbidden",
		"/auth/backchannel-logout|400|invalid_request",
		session + "|503|dependency_unavailable",
		session + "|200|",
		logout + "|204|",
	} {
		if httpMetrics[wantMetric] == 0 {
			t.Fatalf("missing expected HTTP metric %s (got %v)", wantMetric, httpMetrics)
		}
	}
	q := parse(t, callback).Query()
	for _, private := range []string{
		identitytest.Secret, "-canary", account, "employee", binding.Value, c.Value, token,
		pair.Access, pair.Refresh, pair.ID, logoutToken, parse(t, location).Query().Get("nonce"),
		q.Get("state"), q.Get("code"),
	} {
		if private == "" || strings.Contains(observed.String(), private) {
			t.Fatal("authentication material exposed in diagnostics, client errors or return URL")
		}
	}
	want := []authEvent{
		{Action: "login", Outcome: "started"},
		{Action: "callback", Outcome: "accepted"},
		{Action: "session", Outcome: "accepted"},
		{Action: "session", Outcome: "denied"},
		{Action: "csrf", Outcome: "denied"},
		{Action: "backchannel", Outcome: "denied"},
		{Action: "session", Outcome: "unavailable"},
		{Action: "session", Outcome: "accepted"},
		{Action: "logout", Outcome: "accepted"},
		{Action: "revocation", Outcome: "unavailable"},
	}
	if !slices.Equal(logged, want) || !slices.Equal(traced, want) {
		t.Fatalf("missing authentication outcomes in logs or traces (got %d and %d, want %d)", len(logged), len(traced), len(want))
	}
}
