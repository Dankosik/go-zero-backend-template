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

	"example.com/backend/internal/platform/runtime/oteltest"
	identitytest "example.com/backend/tests/fixtures/oidc"
)

func (s authSuite) testBrowserTelemetryDistinguishesDenialOutageAndRecovery(t *testing.T) {
	spans := oteltest.RecordSpans(t)
	metricReader := oteltest.RecordMetrics(t)
	f := s.setup(t)
	logs := captureLogs(t)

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
	checkSession(t, f.api, c)
	r := get(session, c)
	r.Header.Set("Authorization", "Bearer "+pair.Access)
	checkError(r, 401)
	badCSRF := post(confirm, c, `{"value":"body-canary"}`)
	badCSRF.Header.Del("Origin")
	badCSRF.Header.Del("Sec-Fetch-Site")
	checkError(badCSRF, 403)
	logoutToken := f.idp.SignLogout(t, map[string]any{"nonce": "nonce-canary", "jti": "jti-canary"})
	checkError(notice(logoutToken), 400)
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO sessions_offline")
	checkError(get(session, c), 503)
	f.exec(t, "ALTER TABLE sessions_offline RENAME TO identity_sessions")
	checkSession(t, f.api, c)
	expect(t, f.api, post(logout, c, ""), 204)
	observed.WriteString(logs.String())
	var logged, traced []authEvent
	for line := range strings.Lines(logs.String()) {
		var entry struct {
			Msg     string `json:"msg"`
			Action  string `json:"action"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil {
			t.Fatal("invalid structured log entry")
		}
		if entry.Msg == "browser authentication" {
			logged = append(logged, authEvent{Action: entry.Action, Outcome: entry.Outcome})
		}
	}
	for _, sp := range spans.Ended() {
		fmt.Fprint(&observed, sp.Name(), sp.Attributes(), sp.Status(), sp.Events(), sp.Links())
		for _, e := range sp.Events() {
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
	httpMetrics := map[string]uint64{}
	for _, dp := range oteltest.HistogramPoints(t, collected, "http.server.request.duration") {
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
		httpMetrics[route+"|"+status+"|"+errType] += dp.Count
	}
	for _, wantMetric := range []string{
		session + "|401|unauthorized",
		"unmatched|403|forbidden",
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
		identitytest.Secret, "-canary", account, "employee", binding.Value, c.Value,
		pair.Access, pair.ID, logoutToken, parse(t, location).Query().Get("nonce"),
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
	}
	if !slices.Equal(logged, want) || !slices.Equal(traced, want) {
		t.Fatalf("missing authentication outcomes in logs or traces (got %v and %v, want %v)", logged, traced, want)
	}
}
