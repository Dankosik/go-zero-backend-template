package web

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"reflect"
	"strings"

	"github.com/zeromicro/go-zero/core/validation"
	"github.com/zeromicro/go-zero/rest/httpx"
)

var problemCodes = map[int]string{
	http.StatusBadRequest:            "invalid_request",
	http.StatusUnauthorized:          "unauthorized",
	http.StatusForbidden:             "forbidden",
	http.StatusNotFound:              "not_found",
	http.StatusMethodNotAllowed:      "method_not_allowed",
	http.StatusRequestTimeout:        "request_timeout",
	http.StatusConflict:              "conflict",
	http.StatusRequestEntityTooLarge: "too_large",
	http.StatusUnsupportedMediaType:  "unsupported_media_type",
	http.StatusInternalServerError:   "internal",
	http.StatusBadGateway:            "invalid_reply",
	http.StatusServiceUnavailable:    "unavailable",
	http.StatusGatewayTimeout:        "timeout",
}

type statusError interface {
	error
	HTTPStatus() int
}

func Error(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if problem, ok := errors.AsType[statusError](err); ok {
		status = problem.HTTPStatus()
	}
	Problem(w, status)
}

func Problem(w http.ResponseWriter, status int) {
	if problemCodes[status] == "" {
		status = http.StatusInternalServerError
	}
	if status == http.StatusRequestTimeout {
		clear(w.Header())
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout:
		w.Header().Set("Connection", "close")
	}
	writeProblem(w, status, problemCodes[status], http.StatusText(status))
}

func OutcomeUnknown(w http.ResponseWriter) {
	writeProblem(w, http.StatusInternalServerError, "outcome_unknown", "Retry only the original request with the same operation key")
}

func PayloadMismatch(w http.ResponseWriter) {
	writeProblem(w, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", "The operation key is bound to another request")
}

func InProgress(w http.ResponseWriter) {
	writeProblem(w, http.StatusConflict, "idempotency_in_progress", "Retry the same request later")
}

func VersionConflict(w http.ResponseWriter) {
	writeProblem(w, http.StatusConflict, "version_conflict", "Check the latest version before retrying")
}

func DependencyUnavailable(w http.ResponseWriter) {
	writeProblem(w, http.StatusServiceUnavailable, "dependency_unavailable", "A dependency is unavailable")
}

func writeProblem(w http.ResponseWriter, status int, code, title string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}{status, code, title})
}

func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		closeUnread(w, r)
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

func Bind[T any]() func(http.ResponseWriter, *http.Request, int64, *T) bool {
	var body []reflect.StructField
	metadata := false
	for _, field := range reflect.VisibleFields(reflect.TypeFor[T]()) {
		if !field.IsExported() || field.Anonymous {
			continue
		}
		tag := field.Tag
		if tag.Get("path") != "" || tag.Get("form") != "" || tag.Get("header") != "" {
			metadata = true
		} else if tag.Get("json") != "-" {
			body = append(body, field)
		}
	}
	if len(body) == 0 {
		return func(w http.ResponseWriter, r *http.Request, _ int64, dst *T) bool {
			if !NoBody(w, r) {
				return false
			}
			var fresh T
			if httpx.Parse(r, &fresh) != nil {
				Problem(w, http.StatusBadRequest)
				return false
			}
			*dst = fresh
			return true
		}
	}
	if !metadata {
		return Decode[T]
	}
	bodyType := reflect.StructOf(body)
	return func(w http.ResponseWriter, r *http.Request, limit int64, dst *T) bool {
		var fresh T
		query := &http.Request{Method: http.MethodGet, URL: r.URL, Body: http.NoBody}
		if httpx.ParsePath(r, &fresh) != nil || httpx.ParseForm(query, &fresh) != nil || httpx.ParseHeaders(r, &fresh) != nil {
			closeUnread(w, r)
			Problem(w, http.StatusBadRequest)
			return false
		}
		payload := reflect.New(bodyType)
		if !decodeObject(w, r, limit, payload.Interface()) {
			return false
		}
		target := reflect.ValueOf(&fresh).Elem()
		for i, field := range body {
			target.FieldByIndex(field.Index).Set(payload.Elem().Field(i))
		}
		return publish(w, dst, &fresh)
	}
}

func Decode[T any](w http.ResponseWriter, r *http.Request, limit int64, dst *T) bool {
	if dst == nil || reflect.TypeFor[T]().Kind() != reflect.Struct {
		closeUnread(w, r)
		Problem(w, http.StatusInternalServerError)
		return false
	}
	var fresh T
	if !decodeObject(w, r, limit, &fresh) {
		return false
	}
	return publish(w, dst, &fresh)
}

func publish[T any](w http.ResponseWriter, dst, fresh *T) bool {
	if v, ok := any(fresh).(validation.Validator); ok && v.Validate() != nil {
		Problem(w, http.StatusBadRequest)
		return false
	}
	*dst = *fresh
	return true
}

func decodeObject(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	if status := decode(w, r, limit, dst); status != 0 {
		w.Header().Set("Connection", "close")
		Problem(w, status)
		return false
	}
	return true
}

func decode(w http.ResponseWriter, r *http.Request, limit int64, dst any) int {
	if limit <= 0 {
		return http.StatusInternalServerError
	}
	if !jsonMediaType(r.Header) {
		return http.StatusUnsupportedMediaType
	}
	if r.ContentLength > limit {
		return http.StatusRequestEntityTooLarge
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return http.StatusInternalServerError
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if _, exceeded := errors.AsType[*http.MaxBytesError](err); exceeded {
		return http.StatusRequestEntityTooLarge
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return http.StatusRequestTimeout
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return http.StatusInternalServerError
	}
	if err != nil || jsontext.Value(body).Kind() != jsontext.KindBeginObject {
		return http.StatusBadRequest
	}
	if err := json.Unmarshal(body, dst, json.RejectUnknownMembers(true)); err != nil {
		return http.StatusBadRequest
	}
	return 0
}

func jsonMediaType(header http.Header) bool {
	values := header.Values("Content-Type")
	if len(values) != 1 || len(header.Values("Content-Encoding")) != 0 {
		return false
	}
	value := values[0]
	if value == "application/json" {
		return true
	}
	mediaType, params, err := mime.ParseMediaType(value)
	if strings.Contains(value, "*") || strings.Count(value, ";") != len(params) {
		return false
	}
	return err == nil && mediaType == "application/json" &&
		(len(params) == 0 || len(params) == 1 && strings.EqualFold(params["charset"], "utf-8"))
}
