package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"uuid"
)

func postNote(t *testing.T, h http.HandlerFunc, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/notes", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h(w, r)
	return w
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	var p struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if w.Code != wantStatus || w.Header().Get("Content-Type") != "application/problem+json" ||
		json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != wantStatus || p.Code != wantCode {
		t.Fatalf("got %d %s, want %d %s", w.Code, w.Body.String(), wantStatus, wantCode)
	}
}

func TestReadHTTP(t *testing.T) {
	view := NewPreview(Notes{SpaceID: 1}, nil)
	allow := true
	s := &ServiceContext{
		Notes:   Notes{SpaceID: 1},
		Preview: view,
		allowed: func() bool { return allow },
	}
	s.Config.MaxBytes = 4096

	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"get", s.get},
		{"display", s.display},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := postNote(t, tc.handler, `{"id":1}`)
			if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"title":"local","revision":1}` {
				t.Fatalf("%s id=1: got %d %s", tc.name, w.Code, w.Body.String())
			}
			for _, bad := range []string{`{"id":0}`, `{"id":-1}`} {
				assertProblem(t, postNote(t, tc.handler, bad), http.StatusBadRequest, "invalid_request")
			}
			assertProblem(t, postNote(t, tc.handler, `{"id":2}`), http.StatusNotFound, "not_found")
			allow = false
			assertProblem(t, postNote(t, tc.handler, `{"id":1}`), http.StatusForbidden, "forbidden")
			allow = true
		})
	}

	s.allowed = nil
	assertProblem(t, postNote(t, s.get, `{"id":1}`), http.StatusForbidden, "forbidden")
	assertProblem(t, postNote(t, s.display, `{"id":1}`), http.StatusForbidden, "forbidden")
	assertProblem(t, postNote(t, s.rename, `{"id":1,"expected":1,"title":"Draft","op":"0c836250-c340-4b2a-9e48-ffde4cac1191"}`), http.StatusForbidden, "forbidden")
	var nilSvc *ServiceContext
	assertProblem(t, postNote(t, nilSvc.get, `{"id":1}`), http.StatusForbidden, "forbidden")
	assertProblem(t, postNote(t, nilSvc.display, `{"id":1}`), http.StatusForbidden, "forbidden")
	assertProblem(t, postNote(t, nilSvc.rename, `{"id":1,"expected":1,"title":"Draft","op":"0c836250-c340-4b2a-9e48-ffde4cac1191"}`), http.StatusForbidden, "forbidden")
	if s.Ready(t.Context()) || nilSvc.Ready(t.Context()) {
		t.Fatal("ServiceContext with nil DB or nil receiver reported Ready")
	}

	calls := 0
	s.allowed = func() bool {
		calls++
		return calls == 1
	}
	assertProblem(t, postNote(t, s.display, `{"id":1}`), http.StatusForbidden, "forbidden")
	s.allowed = func() bool { return true }
	s.Preview = nil
	assertProblem(t, postNote(t, s.display, `{"id":1}`), http.StatusServiceUnavailable, "unavailable")

	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"permission", ErrPermission, http.StatusForbidden, "forbidden"},
		{"not_found", ErrNotFound, http.StatusNotFound, "not_found"},
		{"timeout", ErrTimeout, http.StatusGatewayTimeout, "timeout"},
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{"unavailable", ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
		{"canceled", context.Canceled, http.StatusInternalServerError, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := postNote(t, func(w http.ResponseWriter, r *http.Request) {
				s.serveRead(w, r, func(context.Context, int64) (Note, error) {
					return Note{}, tc.err
				}, writeNote)
			}, `{"id":1}`)
			if errors.Is(tc.err, context.Canceled) && w.Code == http.StatusServiceUnavailable {
				t.Fatalf("canceled read returned 503")
			}
			assertProblem(t, w, tc.status, tc.code)
		})
	}
}

func TestRenameHTTP(t *testing.T) {
	const opText = "0c836250-c340-4b2a-9e48-ffde4cac1191"
	opID := uuid.MustParse(opText)
	allow := true
	s := &ServiceContext{
		Actor:   7,
		Notes:   Notes{SpaceID: 1},
		allowed: func() bool { return allow },
	}
	s.Config.MaxBytes = 4096

	validBody := `{"id":1,"expected":1,"title":"Draft","op":"` + opText + `"}`
	allow = false
	assertProblem(t, postNote(t, s.rename, validBody), http.StatusForbidden, "forbidden")
	allow = true

	for _, bad := range []string{
		`{"id":0,"expected":1,"title":"Draft","op":"` + opText + `"}`,
		`{"id":1,"expected":0,"title":"Draft","op":"` + opText + `"}`,
		`{"id":1,"expected":` + strconv.FormatInt(math.MaxInt64, 10) + `,"title":"Draft","op":"` + opText + `"}`,
		`{"id":1,"expected":1,"title":"","op":"` + opText + `"}`,
		`{"id":1,"expected":1,"title":"a\u0000b","op":"` + opText + `"}`,
		`{"id":1,"expected":1,"title":"` + strings.Repeat("x", maxTitleBytes+1) + `","op":"` + opText + `"}`,
		`{"id":1,"expected":1,"title":"Draft","op":"not-a-uuid"}`,
		`{"id":1,"expected":1,"title":"Draft","op":"` + strings.ToUpper(opText) + `"}`,
		`{"id":1,"expected":1,"title":"Draft","op":"00000000-0000-0000-0000-000000000000"}`,
	} {
		assertProblem(t, postNote(t, s.rename, bad), http.StatusBadRequest, "invalid_request")
	}

	var gotEdit Edit
	w := postNote(t, func(w http.ResponseWriter, r *http.Request) {
		s.serveRename(w, r, func(_ context.Context, edit Edit) (EditResult, error) {
			gotEdit = edit
			return EditResult{Revision: 2, Changed: true}, nil
		})
	}, validBody)
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"revision":2}` ||
		gotEdit != (Edit{Actor: 7, ID: 1, Expected: 1, Op: opID, Title: "Draft"}) {
		t.Fatalf("rename success: got %d %s edit=%+v", w.Code, w.Body.String(), gotEdit)
	}

	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"version_conflict", ErrVersionConflict, http.StatusConflict, "version_conflict"},
		{"payload_mismatch", ErrPayloadMismatch, http.StatusUnprocessableEntity, "idempotency_payload_mismatch"},
		{"unavailable", ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
		{"outcome_unknown", ErrOutcomeUnknown, http.StatusInternalServerError, "outcome_unknown"},
		{"timeout", ErrTimeout, http.StatusGatewayTimeout, "timeout"},
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{"canceled", context.Canceled, http.StatusInternalServerError, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := postNote(t, func(w http.ResponseWriter, r *http.Request) {
				s.serveRename(w, r, func(context.Context, Edit) (EditResult, error) {
					return EditResult{}, tc.err
				})
			}, validBody)
			if errors.Is(tc.err, context.Canceled) && w.Code == http.StatusServiceUnavailable {
				t.Fatalf("canceled rename returned 503")
			}
			assertProblem(t, w, tc.status, tc.code)
		})
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	if err := run(filepath.Join(t.TempDir(), "missing.yaml"), 1, 7, func() bool { return true }); err == nil {
		t.Fatal("expected missing configuration to fail")
	}
}
