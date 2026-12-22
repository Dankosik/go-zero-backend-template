package web_test

import (
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"

	"example.com/backend/internal/platform/web"
)

type lookup struct {
	ID     int64  `path:"id"`
	Units  int64  `form:"units"`
	Region string `header:"X-Region"`
}

type change struct {
	ID     int64  `path:"id"`
	Units  int64  `form:"units"`
	Region string `header:"X-Region"`
	Value  *int32 `json:"value"`
}

var changeChecks atomic.Int32

func (c *change) Validate() error {
	changeChecks.Add(1)
	if c.ID <= 0 || c.Units < 1 || c.Region == "" || c.Value == nil || *c.Value < 0 {
		return errors.New("invalid change")
	}
	return nil
}

type lookupValidator struct {
	calls atomic.Int32
}

func (v *lookupValidator) Validate(_ *http.Request, input any) error {
	v.calls.Add(1)
	if r, ok := input.(*lookup); !ok || r.Units < 1 {
		return errors.New("invalid lookup")
	}
	return nil
}

func TestPriceRequests(t *testing.T) {
	type price struct {
		ID, Units int64
		Region    string
		Value     int32
	}
	var calls atomic.Int32
	respond := func(w http.ResponseWriter, r *http.Request, p price) {
		calls.Add(1)
		httpx.OkJsonCtx(r.Context(), w, p)
	}
	global := new(lookupValidator)
	httpx.SetValidator(global)
	defer httpx.SetValidator(nil)
	read, edit := web.Bind[lookup](), web.Bind[change]()
	meter := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { w.Header().Set("X-Meter", "local"); next(w, r) }
	}
	const route = "/v1/prices/:id"
	routes := rest.WithMiddlewares([]rest.Middleware{meter},
		rest.Route{Method: "GET", Path: route, Handler: func(w http.ResponseWriter, r *http.Request) {
			var d lookup
			if read(w, r, config().MaxBytes, &d) {
				respond(w, r, price{d.ID, d.Units, d.Region, 0})
			}
		}},
		rest.Route{Method: "PATCH", Path: route, Handler: func(w http.ResponseWriter, r *http.Request) {
			var d change
			if edit(w, r, config().MaxBytes, &d) {
				respond(w, r, price{d.ID, d.Units, d.Region, *d.Value})
			}
		}},
		rest.Route{Method: "POST", Path: "/v1/empty", Handler: func(w http.ResponseWriter, r *http.Request) {
			if web.NoBody(w, r) {
				respond(w, r, price{})
			}
		}},
	)
	s := httptest.NewServer(mounted(t, nil, routes...))
	defer s.Close()
	const path = "/v1/prices/42?units=2"
	const zero = `{"value":0}`
	const jsonType = "application/json"
	const form = "application/x-www-form-urlencoded"
	for _, tc := range []struct {
		method, target, region, media, body string
		chunked                             bool
		status                              int
		global, local                       int32
		value                               int32
	}{
		{"GET", path, "na", "", "", false, 200, 1, 0, 0},
		{"GET", path + "&units=3&id=99", "na", "", "", false, 200, 1, 0, 0},
		{"GET", "/v1/prices/no?units=2", "na", "", "", false, 400, 0, 0, 0},
		{"GET", "/v1/prices/42?units=no", "na", "", "", false, 400, 0, 0, 0},
		{"GET", "/v1/prices/42", "na", "", "", false, 400, 0, 0, 0},
		{"GET", "/v1/prices/42?units=0", "na", "", "", false, 400, 1, 0, 0},
		{"GET", path, "", "", "", false, 400, 0, 0, 0},
		{"GET", path, "na", jsonType, `{"Id":99}`, false, 400, 0, 0, 0},
		{"GET", path, "na", form, "units=99", true, 400, 0, 0, 0},
		{"POST", "/v1/empty", "", jsonType, "{}", false, 400, 0, 0, 0},
		{"PATCH", path + "&id=90&value=66", "na", jsonType, `{"value":7}`, false, 200, 0, 1, 7},
		{"PATCH", path, "na", jsonType, zero, true, 200, 0, 1, 0},
		{"PATCH", path, "na", jsonType, zero + strings.Repeat(" ", 256), true, 413, 0, 0, 0},
		{"PATCH", path, "na", form, "units=99", false, 415, 0, 0, 0},
		{"PATCH", path, "na", jsonType, `{"value":1,"Id":99}`, false, 400, 0, 0, 0},
		{"PATCH", path, "na", jsonType, `{"value":1,"Units":99}`, false, 400, 0, 0, 0},
		{"PATCH", path, "na", jsonType, `{"value":1,"Region":"x"}`, false, 400, 0, 0, 0},
		{"PATCH", path, "na", jsonType, `{"value":1,"value":2}`, false, 400, 0, 0, 0},
		{"PATCH", path, "na", jsonType, zero + zero, false, 400, 0, 0, 0},
		{"PATCH", path, "na", jsonType, `{"value":-1}`, false, 400, 0, 1, 0},
		{"PATCH", path, "na", jsonType, "{}", false, 400, 0, 1, 0},
		{"PATCH", path, "", jsonType, zero, false, 400, 0, 0, 0},
		{"PATCH", "/v1/prices/42", "na", jsonType, zero, false, 400, 0, 0, 0},
	} {
		global.calls.Store(0)
		changeChecks.Store(0)
		calls.Store(0)
		r, err := http.NewRequestWithContext(t.Context(), tc.method, s.URL+tc.target, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		if tc.chunked {
			r.ContentLength = -1
		}
		if tc.region != "" {
			r.Header.Set("X-Region", tc.region)
		}
		if tc.media != "" {
			r.Header.Set("Content-Type", tc.media)
		}
		res, err := s.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tc.status || res.Header.Get("X-Meter") != "local" {
			t.Errorf("%+v: %s %s %s %v", tc, res.Status, res.Header, body, err)
		}
		if global.calls.Load() != tc.global || changeChecks.Load() != tc.local {
			t.Errorf("%+v: global validations %d, local %d", tc, global.calls.Load(), changeChecks.Load())
		}
		if tc.status == 200 {
			var p price
			if json.Unmarshal(body, &p) != nil || p != (price{ID: 42, Units: 2, Region: "na", Value: tc.value}) || calls.Load() != 1 {
				t.Errorf("%+v: calls %d, reply %s", tc, calls.Load(), body)
			}
		} else {
			var problem struct {
				Code string `json:"code"`
			}
			code := map[int]string{400: "invalid_request", 413: "too_large", 415: "unsupported_media_type"}[tc.status]
			if res.Header.Get("Content-Type") != "application/problem+json" || json.Unmarshal(body, &problem) != nil || problem.Code != code || calls.Load() != 0 {
				t.Errorf("%+v: unexpected effect or problem: calls %d, reply %s", tc, calls.Load(), body)
			}
		}
	}
}
