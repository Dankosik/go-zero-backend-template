package web

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"reflect"
	"strings"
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

func Decode[T any](w http.ResponseWriter, r *http.Request, limit int64, dst *T) bool {
	if status := decode(w, r, limit, dst); status != 0 {
		w.Header().Set("Connection", "close")
		Problem(w, status)
		return false
	}
	return true
}

func decode[T any](w http.ResponseWriter, r *http.Request, limit int64, dst *T) int {
	if dst == nil || reflect.TypeFor[T]().Kind() != reflect.Struct || limit <= 0 {
		return http.StatusInternalServerError
	}
	if !jsonMediaType(r.Header) {
		return http.StatusUnsupportedMediaType
	}
	if r.ContentLength > limit {
		return http.StatusRequestEntityTooLarge
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if _, exceeded := errors.AsType[*http.MaxBytesError](err); exceeded {
		return http.StatusRequestEntityTooLarge
	}
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() || r.Context().Err() != nil {
		return http.StatusRequestTimeout
	}
	if err != nil || jsontext.Value(body).Kind() != jsontext.KindBeginObject {
		return http.StatusBadRequest
	}
	var fresh T
	if err := json.Unmarshal(body, &fresh, json.RejectUnknownMembers(true)); err != nil {
		return http.StatusBadRequest
	}
	*dst = fresh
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
