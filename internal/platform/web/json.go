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

func JSON(w http.ResponseWriter, status int, value any, location string) {
	body, err := json.Marshal(value)
	if err != nil {
		clear(w.Header())
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if location != "" {
		w.Header().Set("Location", location)
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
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
	if rw := observedResponse(w); rw != nil && rw.status == 0 {
		rw.code = code
	}
	w.Header().Del("Location")
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, struct { //nolint:errchkjson // HTTP response write failure is tracked by response.Write
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}{status, code, title})
}

func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

func hasMetadataTag(tag reflect.StructTag) bool {
	return tag.Get("path") != "" || tag.Get("form") != "" || tag.Get("header") != ""
}

func hasMetadataFields(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return false
	}
	for _, field := range reflect.VisibleFields(t) {
		if field.IsExported() && !field.Anonymous && hasMetadataTag(field.Tag) {
			return true
		}
	}
	return false
}

func jsonTag(tag reflect.StructTag) (string, bool) {
	raw := tag.Get("json")
	if raw == "-" {
		return "", true
	}
	name, _, _ := strings.Cut(raw, ",")
	return name, false
}

func fieldAncestors(t reflect.Type, index []int) (jsonIgnored, underNamed, unsettablePtr bool) {
	cur := t
	for _, i := range index[:len(index)-1] {
		sf := cur.Field(i)
		name, ignored := jsonTag(sf.Tag)
		if ignored {
			jsonIgnored = true
		}
		if name != "" {
			underNamed = true
		}
		if sf.Type.Kind() == reflect.Pointer {
			if !sf.IsExported() {
				unsettablePtr = true
			}
			cur = sf.Type.Elem()
		} else {
			cur = sf.Type
		}
	}
	return jsonIgnored, underNamed, unsettablePtr
}

func setFieldByIndex(target reflect.Value, index []int, val reflect.Value) {
	cur := target
	for _, i := range index[:len(index)-1] {
		cur = cur.Field(i)
		if cur.Kind() == reflect.Pointer {
			if cur.IsNil() {
				cur.Set(reflect.New(cur.Type().Elem()))
			}
			cur = cur.Elem()
		}
	}
	cur.Field(index[len(index)-1]).Set(val)
}

func inspectBindFields(t reflect.Type) (body []reflect.StructField, paths [][]int, metadata, invalid bool) {
	for _, field := range reflect.VisibleFields(t) {
		jsonIgnored, underNamed, unsettablePtr := fieldAncestors(t, field.Index)
		if field.Anonymous {
			name, ignored := jsonTag(field.Tag)
			if field.IsExported() && !ignored && name != "" && !jsonIgnored && !underNamed {
				if hasMetadataFields(field.Type) || unsettablePtr {
					invalid = true
					continue
				}
				body = append(body, reflect.StructField{Name: field.Name, Type: field.Type, Tag: field.Tag})
				paths = append(paths, field.Index)
			}
			continue
		}
		if !field.IsExported() {
			continue
		}
		if hasMetadataTag(field.Tag) {
			metadata = true
			continue
		}
		_, ignored := jsonTag(field.Tag)
		if ignored || jsonIgnored || underNamed {
			continue
		}
		if unsettablePtr {
			invalid = true
			continue
		}
		body = append(body, reflect.StructField{Name: field.Name, Type: field.Type, Tag: field.Tag})
		paths = append(paths, field.Index)
	}
	return body, paths, metadata, invalid
}

func Bind[T any]() func(http.ResponseWriter, *http.Request, int64, *T) bool {
	failClosed := func(w http.ResponseWriter, _ *http.Request, _ int64, _ *T) bool {
		Problem(w, http.StatusInternalServerError)
		return false
	}
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		return failClosed
	}
	body, bodyPaths, metadata, invalid := inspectBindFields(t)
	if invalid {
		return failClosed
	}
	if len(body) == 0 {
		return func(w http.ResponseWriter, r *http.Request, _ int64, dst *T) bool {
			if dst == nil {
				Problem(w, http.StatusInternalServerError)
				return false
			}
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
		if dst == nil {
			Problem(w, http.StatusInternalServerError)
			return false
		}
		var fresh T
		query := &http.Request{Method: http.MethodGet, URL: r.URL, Body: http.NoBody}
		if httpx.ParsePath(r, &fresh) != nil || httpx.ParseForm(query, &fresh) != nil || httpx.ParseHeaders(r, &fresh) != nil {
			Problem(w, http.StatusBadRequest)
			return false
		}
		payload := reflect.New(bodyType)
		if !decodeObject(w, r, limit, payload.Interface()) {
			return false
		}
		target := reflect.ValueOf(&fresh).Elem()
		for i, index := range bodyPaths {
			setFieldByIndex(target, index, payload.Elem().Field(i))
		}
		return publish(w, dst, &fresh)
	}
}

func Decode[T any](w http.ResponseWriter, r *http.Request, limit int64, dst *T) bool {
	t := reflect.TypeFor[T]()
	if dst == nil || t.Kind() != reflect.Struct || hasMetadataFields(t) {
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
	body, status := readBody(w, r, limit)
	if status != 0 {
		Problem(w, status)
		return false
	}
	if jsontext.Value(body).Kind() != jsontext.KindBeginObject || json.Unmarshal(body, dst, json.RejectUnknownMembers(true)) != nil {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, int) {
	if limit <= 0 {
		return nil, http.StatusInternalServerError
	}
	if !jsonMediaType(r.Header) {
		return nil, http.StatusUnsupportedMediaType
	}
	if r.ContentLength > limit {
		return nil, http.StatusRequestEntityTooLarge
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return nil, http.StatusInternalServerError
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err == nil {
		if rw := observedResponse(w); rw != nil {
			rw.unreadBody = false
		}
	} else if _, exceeded := errors.AsType[*http.MaxBytesError](err); exceeded {
		return nil, http.StatusRequestEntityTooLarge
	} else if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil, http.StatusRequestTimeout
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return nil, http.StatusInternalServerError
	}
	if err != nil {
		return nil, http.StatusBadRequest
	}
	return body, 0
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
