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
	"slices"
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

type StatusError int

func (s StatusError) Error() string   { return http.StatusText(int(s)) }
func (s StatusError) HTTPStatus() int { return int(s) }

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
	}{Status: status, Code: code, Title: title})
}

func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

func hasMetadataTag(tag reflect.StructTag) bool {
	_, path := tag.Lookup("path")
	_, form := tag.Lookup("form")
	_, header := tag.Lookup("header")
	return path || form || header
}

func hasMetadataFields(t reflect.Type) bool {
	seen := make(map[reflect.Type]bool)
	var visit func(reflect.Type) bool
	visit = func(t reflect.Type) bool {
		if seen[t] {
			return false
		}
		seen[t] = true
		switch t.Kind() {
		case reflect.Array, reflect.Slice, reflect.Pointer:
			return visit(t.Elem())
		case reflect.Map:
			return visit(t.Key()) || visit(t.Elem())
		case reflect.Struct:
			for field := range t.Fields() {
				if (field.IsExported() || field.Anonymous) && (hasMetadataTag(field.Tag) || visit(field.Type)) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return visit(t)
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

type bindFields struct {
	root     reflect.Type
	visiting map[reflect.Type]bool
	body     []reflect.StructField
	paths    [][]int
	metadata bool
}

func (b *bindFields) collect(t reflect.Type, prefix []int) bool {
	if t.Kind() != reflect.Struct || b.visiting[t] {
		return false
	}
	b.visiting[t] = true
	defer delete(b.visiting, t)
	for field := range t.Fields() {
		if !b.collectField(field, prefix) {
			return false
		}
	}
	return true
}

func (b *bindFields) collectField(field reflect.StructField, prefix []int) bool {
	if !field.IsExported() && !field.Anonymous {
		return true
	}
	index := slices.Concat(prefix, field.Index)
	visible, ok := b.root.FieldByName(field.Name)
	if !ok || !slices.Equal(index, visible.Index) {
		return false
	}
	if hasMetadataTag(field.Tag) {
		if field.Anonymous {
			return false
		}
		b.metadata = true
		return true
	}
	if (!field.Anonymous || field.Tag != "") && hasMetadataFields(field.Type) {
		return false
	}
	raw := field.Tag.Get("json")
	if raw == "-" {
		return true
	}
	if field.Anonymous && (raw == "" || strings.HasPrefix(raw, ",")) {
		embedded := field.Type
		if embedded.Kind() == reflect.Pointer {
			if !field.IsExported() {
				return false
			}
			embedded = embedded.Elem()
		}
		return b.collect(embedded, index)
	}
	if !field.IsExported() {
		return false
	}
	b.body = append(b.body, reflect.StructField{Name: field.Name, Type: field.Type, Tag: field.Tag})
	b.paths = append(b.paths, index)
	return true
}

func Bind[T any]() func(http.ResponseWriter, *http.Request, int64, *T) bool {
	failClosed := func(w http.ResponseWriter, _ *http.Request, _ int64, _ *T) bool {
		Problem(w, http.StatusInternalServerError)
		return false
	}
	fields := bindFields{root: reflect.TypeFor[T](), visiting: make(map[reflect.Type]bool)}
	if !fields.collect(fields.root, nil) {
		return failClosed
	}
	if len(fields.body) == 0 {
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
	if !fields.metadata {
		return Decode[T]
	}
	bodyType, bodyPaths := reflect.StructOf(fields.body), fields.paths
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
	if err != nil {
		switch {
		case isMaxBytesError(err):
			return nil, http.StatusRequestEntityTooLarge
		case errors.Is(err, os.ErrDeadlineExceeded):
			return nil, http.StatusRequestTimeout
		case r.Context().Err() != nil:
			clear(w.Header())
			return nil, http.StatusInternalServerError
		default:
			return nil, http.StatusBadRequest
		}
	}
	if rw := observedResponse(w); rw != nil {
		rw.unreadBody = false
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return nil, http.StatusInternalServerError
	}
	return body, 0
}

func isMaxBytesError(err error) bool {
	_, ok := errors.AsType[*http.MaxBytesError](err)
	return ok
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
