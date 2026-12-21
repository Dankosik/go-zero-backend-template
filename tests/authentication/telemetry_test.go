//go:build auth

package authentication_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/identitytest"

	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestBrowserTelemetryDistinguishesDenialOutageRecoveryAndFailedRevocation(t *testing.T) {
	f := setup(t)
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(provider)
	logs := logtest.NewCollector(t)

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
	var logged, traced []string
	for line := range strings.Lines(logs.String()) {
		var entry struct{ Content, Action, Outcome string }
		if json.Unmarshal([]byte(line), &entry) != nil {
			t.Fatal("invalid structured log entry")
		}
		if entry.Content == "browser authentication" {
			logged = append(logged, entry.Action+" "+entry.Outcome)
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
			traced = append(traced, fields["action"]+" "+fields["outcome"])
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
	want := []string{
		"login started", "callback accepted", "session accepted", "session denied",
		"csrf denied", "backchannel denied", "session unavailable", "session accepted",
		"logout accepted", "revocation unavailable",
	}
	if !slices.Equal(logged, want) || !slices.Equal(traced, want) {
		t.Fatalf("missing authentication outcomes in logs or traces (got %d and %d, want %d)", len(logged), len(traced), len(want))
	}
}
