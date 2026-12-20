package web_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
		w.Code != status || body.Status != status || body.Code != code || body.Title == "" {
		t.Fatalf("want %d %s, got %d %s %s", status, code, w.Code, w.Header(), w.Body)
	}
}

func TestProblem(t *testing.T) {
	for status, code := range map[int]string{
		400: "invalid_request", 401: "unauthorized", 403: "forbidden", 404: "not_found",
		405: "method_not_allowed", 408: "request_timeout", 409: "conflict", 413: "too_large",
		415: "unsupported_media_type", 500: "internal", 502: "invalid_reply",
		503: "unavailable", 504: "timeout",
	} {
		w := httptest.NewRecorder()
		web.Problem(w, status)
		checkProblem(t, w, status, code)
	}
	w := httptest.NewRecorder()
	web.Problem(w, 999)
	checkProblem(t, w, 500, "internal")
	w = httptest.NewRecorder()
	web.OutcomeUnknown(w)
	checkProblem(t, w, 500, "outcome_unknown")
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
		{}, {"Content-Type": {"text/plain"}},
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
