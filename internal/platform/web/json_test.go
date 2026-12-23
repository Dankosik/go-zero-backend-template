package web_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/zeromicro/go-zero/rest/httpx"

	"example.com/backend/internal/platform/web"
)

func checkProblem(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var body struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	err := json.Unmarshal(w.Body.Bytes(), &body, json.RejectUnknownMembers(true))
	if err != nil || w.Header().Get("Content-Type") != "application/problem+json" ||
		w.Code != status || body.Status != status || body.Code != code || body.Title == "" ||
		strings.Contains(w.Body.String(), "private-marker") {
		t.Fatalf("want %d %s, got %d %s %s", status, code, w.Code, w.Header(), w.Body)
	}
}

type statusError int

func (statusError) Error() string     { return "private-marker" }
func (e statusError) HTTPStatus() int { return int(e) }

func TestProblem(t *testing.T) {
	for status, code := range map[int]string{
		400: "invalid_request", 401: "unauthorized", 403: "forbidden", 404: "not_found",
		405: "method_not_allowed", 408: "request_timeout", 409: "conflict", 413: "too_large",
		415: "unsupported_media_type", 500: "internal", 502: "invalid_reply",
		503: "unavailable", 504: "timeout",
	} {
		w := httptest.NewRecorder()
		web.Problem(w, status)
		if w.Result().Header.Get("Cache-Control") != "" {
			t.Fatal("ordinary problem unexpectedly overrides the application's cache policy")
		}
		checkProblem(t, w, status, code)
		cause := statusError(status)
		for _, err := range []error{cause, fmt.Errorf("private-marker: %w", cause)} {
			w := httptest.NewRecorder()
			web.Error(w, err)
			checkProblem(t, w, status, code)
		}
	}
	for _, err := range []error{errors.New("private-marker"), statusError(422), statusError(429)} {
		w := httptest.NewRecorder()
		web.Error(w, err)
		checkProblem(t, w, 500, "internal")
	}
	w := httptest.NewRecorder()
	web.Problem(w, 999)
	checkProblem(t, w, 500, "internal")
	w = httptest.NewRecorder()
	web.OutcomeUnknown(w)
	checkProblem(t, w, 500, "outcome_unknown")
}

func TestErrorIgnoresGlobalHandler(t *testing.T) {
	if os.Getenv("WEB_GLOBAL_HANDLER") != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "WEB_GLOBAL_HANDLER=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("global handler: %v\n%s", err, out)
		}
		return
	}
	httpx.SetErrorHandlerCtx(func(_ context.Context, err error) (int, any) {
		return http.StatusBadRequest, map[string]string{"cause": err.Error()}
	})
	w := httptest.NewRecorder()
	web.Error(w, errors.New("private-marker"))
	checkProblem(t, w, 500, "internal")

	w = httptest.NewRecorder()
	web.Error(w, web.StatusError(http.StatusNotFound))
	checkProblem(t, w, http.StatusNotFound, "not_found")
}

func TestBindGuardsNonStructAndNilTarget(t *testing.T) {
	w := httptest.NewRecorder()
	var n int
	if web.Bind[int]()(w, request(`{}`), 256, &n) {
		t.Fatal("Bind[int] unexpectedly succeeded")
	}
	checkProblem(t, w, http.StatusInternalServerError, "internal")

	w = httptest.NewRecorder()
	if web.Bind[query]()(w, httptest.NewRequest(http.MethodGet, "/?units=2", http.NoBody), 256, nil) {
		t.Fatal("Bind[query] accepted nil target")
	}
	checkProblem(t, w, http.StatusInternalServerError, "internal")

	type metaBody struct {
		ID    string `form:"id"`
		Value int    `json:"value"`
	}
	w = httptest.NewRecorder()
	if web.Bind[metaBody]()(w, request(`{"value":1}`), 256, nil) {
		t.Fatal("Bind[metaBody] accepted nil target")
	}
	checkProblem(t, w, http.StatusInternalServerError, "internal")
}

type input struct {
	Count *int    `json:"count"`
	Label *string `json:"label"`
}

func request(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	return r
}

type quantity struct {
	Value int `json:"value"`
}

var validations int

func (q *quantity) Validate() error {
	validations++
	if q.Value < 0 {
		return errors.New("negative quantity")
	}
	return nil
}

type globalValidator int

func (g *globalValidator) Validate(*http.Request, any) error {
	*g++
	return nil
}

type query struct {
	Units  int `form:"units"`
	Checks int `form:"-"`
}

func (q *query) Validate() error {
	q.Checks++
	return nil
}

func TestBodylessRequestUsesLocalValidatorOnce(t *testing.T) {
	var calls globalValidator
	httpx.SetValidator(&calls)
	defer httpx.SetValidator(nil)
	req := httptest.NewRequest(http.MethodGet, "/?units=2", http.NoBody)
	w := httptest.NewRecorder()
	var q query
	if !web.Bind[query]()(w, req, 256, &q) || q.Units != 2 || q.Checks != 1 || calls != 0 {
		t.Fatalf("query=%+v global=%d response=%s", q, calls, w.Body)
	}
}

func TestDecodeValidatesBeforePublishing(t *testing.T) {
	var calls globalValidator
	httpx.SetValidator(&calls)
	defer httpx.SetValidator(nil)
	for _, tc := range []struct {
		body         string
		ok           bool
		value, count int
	}{
		{`{"value":-1}`, false, 42, 1},
		{`{"value":0}`, true, 0, 1},
		{`{"value":5,"value":6}`, false, 42, 0},
		{`{"value":`, false, 42, 0},
	} {
		validations = 0
		dst := quantity{Value: 42}
		w := httptest.NewRecorder()
		if ok := web.Decode(w, request(tc.body), 256, &dst); ok != tc.ok || dst.Value != tc.value || validations != tc.count || calls != 0 {
			t.Errorf("%s: ok=%v value=%d local=%d global=%d", tc.body, ok, dst.Value, validations, calls)
		}
		if !tc.ok {
			checkProblem(t, w, 400, "invalid_request")
		}
	}
}

func TestDecodeRequiresOneStrictObject(t *testing.T) {
	w := httptest.NewRecorder()
	if web.Decode(w, request("{}"), 0, &input{}) {
		t.Fatal("accepted missing body limit")
	}
	checkProblem(t, w, 500, "internal")
	for _, invalid := range []string{
		"", "null", "[]", "{", "{} null", "{} trailing",
		`{"Count":1}`, `{"count":1,"extra":2}`, `{"count":1,"count":2}`,
		`{"count":1,"\u0063ount":2}`, `{"count":"1"}`, `{"count":1.0}`, `{"count":1e0}`,
		"{\"label\":\"\xff\"}",
	} {
		w := httptest.NewRecorder()
		var dst input
		if web.Decode(w, request(invalid), 256, &dst) || dst.Count != nil || dst.Label != nil {
			t.Fatalf("accepted or partially published %q", invalid)
		}
		checkProblem(t, w, 400, "invalid_request")
	}
}

func TestDecodeCountsActualBytesIncludingWhitespace(t *testing.T) {
	const body = " \n{\"count\":0}\t"
	for _, length := range []int64{-1, int64(len(body))} {
		r := request(body)
		r.ContentLength = length
		r.Header.Set("Content-Type", "application/json; charset=UTF-8")
		w := httptest.NewRecorder()
		dst := input{Label: new(string)}
		if !web.Decode(w, r, int64(len(body)), &dst) || dst.Label != nil || dst.Count == nil || *dst.Count != 0 {
			t.Fatalf("expected a fresh object at the exact limit, got %+v %s", dst, w.Body)
		}
		r = request(body)
		r.ContentLength = length
		if web.Decode(w, r, int64(len(body)-1), &dst) {
			t.Fatal("accepted oversized body")
		}
		checkProblem(t, w, 413, "too_large")
	}
}

func TestDecodeRejectsUnsupportedRepresentation(t *testing.T) {
	for _, h := range []http.Header{
		{},
		{"Content-Type": {"text/plain"}},
		{"Content-Type": {"application/json; charset=iso-8859-1"}},
		{"Content-Type": {"application/json; charset*=bad"}},
		{"Content-Type": {"application/json; charset*0=utf-; charset*1=8"}},
		{"Content-Type": {"application/json; charset=iso-8859-1; charset*=utf-8''utf-8"}},
		{"Content-Type": {"application/json; charset=utf-8; charset=utf-8"}},
		{"Content-Type": {"application/json", "text/plain"}},
		{"Content-Type": {"application/json"}, "Content-Encoding": {"gzip"}},
	} {
		r := request("{}")
		r.Header = h
		w := httptest.NewRecorder()
		if web.Decode(w, r, 256, &input{}) {
			t.Errorf("accepted headers %v", h)
			continue
		}
		checkProblem(t, w, 415, "unsupported_media_type")
	}
}
