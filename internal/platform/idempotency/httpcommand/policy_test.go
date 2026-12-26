package httpcommand_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

func TestPolicy(t *testing.T) {
	const key = "30000000-0000-4000-8000-0000000000ab"
	type body struct {
		Name string `json:"name"`
	}
	var approvals, calls, successes int
	write := httpcommand.Policy[string]{
		Scopes:   []string{"write"},
		MaxBytes: 64,
		Authorize: func(context.Context) (string, error) {
			approvals++
			return "sam", nil
		},
		Problem: func(_ context.Context, w http.ResponseWriter, err error) {
			web.Error(w, err)
		},
	}
	other := write
	op := func(_ context.Context, actor, id string, req body) (string, error) {
		calls++
		if actor != "sam" || id != key || req.Name != "item" {
			t.Fatalf("unexpected input %q %q %+v", actor, id, req)
		}
		if calls == 1 {
			return "ignored", web.StatusError(http.StatusConflict)
		}
		return "saved", nil
	}
	success := func(w http.ResponseWriter, value string) {
		successes++
		if value != "saved" {
			t.Errorf("unexpected result %q", value)
		}
		w.WriteHeader(http.StatusNoContent)
	}
	next := func(w http.ResponseWriter, r *http.Request) {
		write.JSON(w, r, `"`+strings.ToUpper(key)+`"`, op, success)
	}
	for name, incomplete := range map[string]httpcommand.Policy[string]{
		"missing_authorize": {Scopes: write.Scopes, Problem: write.Problem},
		"missing_problem":   {Scopes: write.Scopes, Authorize: write.Authorize},
	} {
		t.Run(name, func(t *testing.T) {
			mux := http.NewServeMux()
			register := web.MustProtect(mux, map[string]web.RoutePolicy{"write": incomplete.Route()})
			defer func() {
				if recover() == nil {
					t.Fatal("registration accepted an incomplete policy")
				}
				if _, pattern := mux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/write", nil)); pattern != "" {
					t.Fatalf("registered refused pattern %s", pattern)
				}
			}()
			register("POST /write", "write", write.Scopes, next)
		})
	}
	mux := http.NewServeMux()
	register := web.MustProtect(mux, map[string]web.RoutePolicy{"write": write.Route(), "other": other.Route()})
	register("POST /write", "write", write.Scopes, next)
	register("POST /other", "other", write.Scopes, next)
	mux.HandleFunc("POST /missing", next)
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/missing", http.StatusInternalServerError},
		{"/other", http.StatusInternalServerError},
		{"/write", http.StatusConflict},
		{"/write", http.StatusNoContent},
	} {
		data := strings.NewReader(`{"name":"item"}`)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, data)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != tc.want || tc.want == http.StatusInternalServerError && int64(data.Len()) != data.Size() {
			t.Fatalf("%s status=%d unread=%d", tc.path, w.Code, data.Len())
		}
	}
	if approvals != 3 || calls != 2 || successes != 1 {
		t.Fatalf("approvals=%d calls=%d successes=%d", approvals, calls, successes)
	}
}
