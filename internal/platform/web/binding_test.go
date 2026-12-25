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
	t.Cleanup(func() { httpx.SetValidator(nil) })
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
	s := httptest.NewTestServer(t, mounted(t, nil, routes...))
	client := s.Client()
	const path = "/v1/prices/42?units=2"
	const zero = `{"value":0}`
	const jsonType = "application/json"
	const form = "application/x-www-form-urlencoded"
	type priceCase struct {
		name    string
		method  string
		target  string
		region  string
		media   string
		body    string
		chunked bool
		status  int
		code    string
		global  int32
		local   int32
		value   int32
	}
	for _, tc := range []priceCase{
		{name: "get_valid_first_query_wins", method: "GET", target: path + "&units=3&id=99", region: "na", status: 200, global: 1},
		{name: "get_invalid_path_id", method: "GET", target: "/v1/prices/no?units=2", region: "na", status: 400, code: "invalid_request"},
		{name: "get_missing_units", method: "GET", target: "/v1/prices/42", region: "na", status: 400, code: "invalid_request"},
		{name: "get_validator_rejects_zero_units", method: "GET", target: "/v1/prices/42?units=0", region: "na", status: 400, code: "invalid_request", global: 1},
		{name: "get_missing_region_header", method: "GET", target: path, status: 400, code: "invalid_request"},
		{name: "get_rejects_json_body", method: "GET", target: path, region: "na", media: jsonType, body: `{"Id":99}`, status: 400, code: "invalid_request"},
		{name: "get_rejects_chunked_form_body", method: "GET", target: path, region: "na", media: form, body: "units=99", chunked: true, status: 400, code: "invalid_request"},
		{name: "post_empty_rejects_body", method: "POST", target: "/v1/empty", media: jsonType, body: "{}", status: 400, code: "invalid_request"},
		{name: "patch_valid_body_and_metadata", method: "PATCH", target: path + "&units=3&id=90&value=66", region: "na", media: jsonType, body: `{"value":7}`, status: 200, local: 1, value: 7},
		{name: "patch_valid_chunked_zero", method: "PATCH", target: path, region: "na", media: jsonType, body: zero, chunked: true, status: 200, local: 1},
		{name: "patch_chunked_oversized", method: "PATCH", target: path, region: "na", media: jsonType, body: zero + strings.Repeat(" ", 256), chunked: true, status: 413, code: "too_large"},
		{name: "patch_unsupported_media_type", method: "PATCH", target: path, region: "na", media: form, body: "units=99", status: 415, code: "unsupported_media_type"},
		{name: "patch_rejects_path_field_in_json", method: "PATCH", target: path, region: "na", media: jsonType, body: `{"value":1,"Id":99}`, status: 400, code: "invalid_request"},
		{name: "patch_rejects_form_field_in_json", method: "PATCH", target: path, region: "na", media: jsonType, body: `{"value":1,"Units":99}`, status: 400, code: "invalid_request"},
		{name: "patch_rejects_header_field_in_json", method: "PATCH", target: path, region: "na", media: jsonType, body: `{"value":1,"Region":"x"}`, status: 400, code: "invalid_request"},
		{name: "patch_rejects_duplicate_json_key", method: "PATCH", target: path, region: "na", media: jsonType, body: `{"value":1,"value":2}`, status: 400, code: "invalid_request"},
		{name: "patch_rejects_trailing_json", method: "PATCH", target: path, region: "na", media: jsonType, body: zero + zero, status: 400, code: "invalid_request"},
		{name: "patch_validator_rejects_negative", method: "PATCH", target: path, region: "na", media: jsonType, body: `{"value":-1}`, status: 400, code: "invalid_request", local: 1},
		{name: "patch_validator_rejects_missing_value", method: "PATCH", target: path, region: "na", media: jsonType, body: "{}", status: 400, code: "invalid_request", local: 1},
		{name: "patch_missing_region_header", method: "PATCH", target: path, media: jsonType, body: zero, status: 400, code: "invalid_request"},
		{name: "patch_missing_units_query", method: "PATCH", target: "/v1/prices/42", region: "na", media: jsonType, body: zero, status: 400, code: "invalid_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			res, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != tc.status || res.Header.Get("X-Meter") != "local" {
				t.Fatalf("%s %s %s %v", res.Status, res.Header, body, err)
			}
			if global.calls.Load() != tc.global || changeChecks.Load() != tc.local {
				t.Fatalf("global validations %d (want %d), local %d (want %d)", global.calls.Load(), tc.global, changeChecks.Load(), tc.local)
			}
			if tc.status == 200 {
				var p price
				if json.Unmarshal(body, &p) != nil || p != (price{ID: 42, Units: 2, Region: "na", Value: tc.value}) || calls.Load() != 1 {
					t.Fatalf("calls %d, reply %s", calls.Load(), body)
				}
				return
			}
			checkProblemParts(t, res.StatusCode, res.Header, body, tc.status, tc.code)
			if calls.Load() != 0 {
				t.Fatalf("handler executed %d times on rejected request", calls.Load())
			}
		})
	}
}

type embeddedPath struct {
	ID string `path:"id"`
}

type embeddedBody struct {
	Room string `json:"room"`
}

type goctlMixedRequest struct {
	embeddedPath
	embeddedBody
	Tenant string  `header:"X-Tenant"`
	Source *string `json:"source,optional"` //nolint:staticcheck // SA5008: goctl optional tag option
	Caller string  `json:"-"`
}

func rejectMetadataBody[T comparable](t *testing.T, before T, payload string) {
	t.Helper()
	for name, bind := range map[string]func(http.ResponseWriter, *http.Request, int64, *T) bool{
		"Bind": web.Bind[T](), "Decode": web.Decode[T],
	} {
		t.Run(name, func(t *testing.T) {
			dst := before
			var rejected bool
			serve := mounted(t, nil, rest.Route{
				Method: http.MethodPatch,
				Path:   "/v1/reservations/:id",
				Handler: func(w http.ResponseWriter, r *http.Request) {
					rejected = !bind(w, r, 256, &dst)
				},
			})
			body := strings.NewReader(payload)
			r := httptest.NewRequest(http.MethodPatch, "/v1/reservations/path-id?units=2&units=3", body)
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Region", "na")
			w := httptest.NewRecorder()
			serve(w, r)
			if !rejected || dst != before || body.Len() != len(payload) {
				t.Fatalf("rejected=%v dst=%+v read=%d", rejected, dst, len(payload)-body.Len())
			}
			checkProblem(t, w, http.StatusInternalServerError, "internal")
		})
	}
}

func TestMetadataCannotEnterThroughJSON(t *testing.T) {
	t.Run("AmbiguousEmbedding", func(t *testing.T) {
		type Reservation struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		type request struct {
			embeddedPath
			Reservation
		}
		rejectMetadataBody(t, request{embeddedPath: embeddedPath{ID: "original"}}, `{"ID":"body-id","id":"second","room":"R1"}`)
	})
	t.Run("ShadowedField", func(t *testing.T) {
		type request struct {
			embeddedPath
			ID string `json:"id"`
		}
		rejectMetadataBody(t, request{ID: "original"}, `{"ID":"body-id","id":"second"}`)
	})
	t.Run("NamedField", func(t *testing.T) {
		type details struct {
			Region string `header:"X-Region"`
		}
		type request struct {
			Details details `json:"details"`
		}
		rejectMetadataBody(t, request{Details: details{Region: "original"}}, `{"details":{"Region":"spoof"}}`)
	})
	t.Run("TaggedEmbedding", func(t *testing.T) {
		type request struct {
			embeddedPath `json:",inline"`
			Room         string `json:"room"`
		}
		rejectMetadataBody(t, request{Room: "original"}, `{"room":"R1"}`)
	})
	t.Run("TaggedAnonymousField", func(t *testing.T) {
		type Region struct{ Name string }
		type request struct {
			Region `header:"X-Region"`
		}
		rejectMetadataBody(t, request{Region{Name: "original"}}, `{"Name":"spoof"}`)
	})
	t.Run("MixedCollection", func(t *testing.T) {
		type item struct {
			Units int `form:"units"`
		}
		type request struct {
			ID    string                 `path:"id"`
			Items *map[string][][1]*item `json:"items"`
		}
		rejectMetadataBody(t, request{ID: "original"}, `{"items":{"a":[[{"Units":9}]]}}`)
	})
}

func TestRecursiveRequestFields(t *testing.T) {
	type node struct {
		Next *node  `json:"next"`
		Name string `json:"name"`
	}
	for _, read := range []func(http.ResponseWriter, *http.Request, int64, *node) bool{web.Bind[node](), web.Decode[node]} {
		w := httptest.NewRecorder()
		var dst node
		if !read(w, request(`{"next":{"name":"child"}}`), 256, &dst) || dst.Next == nil || dst.Next.Name != "child" {
			t.Fatalf("recursive JSON = %+v, status %d", dst, w.Code)
		}
	}
	type Recursive struct {
		*Recursive
		ID   string `path:"id"`
		Room string `json:"room"`
	}
	rejectMetadataBody(t, Recursive{ID: "original"}, `{"room":"R1"}`)
}

func TestGoctlBindingIsolatesMetadataAndIdentity(t *testing.T) {
	t.Run("FailClosedGuards", func(t *testing.T) {
		for name, run := range map[string]func(http.ResponseWriter, *http.Request) bool{
			"decode_direct_meta": func(w http.ResponseWriter, r *http.Request) bool { return web.Decode(w, r, 256, new(change)) },
			"decode_embedded_meta": func(w http.ResponseWriter, r *http.Request) bool {
				return web.Decode(w, r, 256, new(goctlMixedRequest))
			},
			"decode_path_only":  func(w http.ResponseWriter, r *http.Request) bool { return web.Decode(w, r, 256, new(lookup)) },
			"decode_non_struct": func(w http.ResponseWriter, r *http.Request) bool { return web.Decode(w, r, 256, new(int)) },
			"decode_nil_dst":    func(w http.ResponseWriter, r *http.Request) bool { return web.Decode[input](w, r, 256, nil) },
			"bind_non_struct":   func(w http.ResponseWriter, r *http.Request) bool { return web.Bind[int]()(w, r, 256, new(int)) },
			"bind_nil_bodyless": func(w http.ResponseWriter, r *http.Request) bool { return web.Bind[lookup]()(w, r, 256, nil) },
			"bind_nil_mixed": func(w http.ResponseWriter, r *http.Request) bool {
				return web.Bind[goctlMixedRequest]()(w, r, 256, nil)
			},
		} {
			body := strings.NewReader(`{"room":"R1"}`)
			r := httptest.NewRequest(http.MethodPost, "/", body)
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			if run(w, r) {
				t.Fatalf("%s unexpectedly succeeded", name)
			}
			checkProblem(t, w, http.StatusInternalServerError, "internal")
			if body.Len() == 0 {
				t.Fatalf("%s read request body before failing closed", name)
			}
		}
	})

	callRoute := func(t *testing.T, serve http.HandlerFunc, method, target, tenant, body string) (int, []byte) {
		t.Helper()
		var rdr io.Reader = http.NoBody
		if body != "" {
			rdr = strings.NewReader(body)
		}
		r := httptest.NewRequest(method, target, rdr)
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		if tenant != "" {
			r.Header.Set("X-Tenant", tenant)
		}
		w := httptest.NewRecorder()
		serve(w, r)
		return w.Code, w.Body.Bytes()
	}

	t.Run("MixedEmbeddedMetadataAndBody", func(t *testing.T) {
		var calls atomic.Int32
		bindMixed := web.Bind[goctlMixedRequest]()
		serve := mounted(t, nil, rest.Route{Method: http.MethodPatch, Path: "/v1/reservations/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
			var req goctlMixedRequest
			if !bindMixed(w, r, 256, &req) {
				return
			}
			calls.Add(1)
			src := ""
			if req.Source != nil {
				src = *req.Source
			}
			web.JSON(w, http.StatusOK, map[string]string{
				"id": req.ID, "tenant": req.Tenant, "room": req.Room,
				"source": src, "caller": req.Caller,
			}, "")
		}})

		status, raw := callRoute(t, serve, http.MethodPatch, "/v1/reservations/res-1?id=spoof&room=R9&caller=admin", "tenant-a", `{"room":"R1","source":"portal"}`)
		var got map[string]string
		if status != http.StatusOK || json.Unmarshal(raw, &got) != nil ||
			got["id"] != "res-1" || got["tenant"] != "tenant-a" || got["room"] != "R1" ||
			got["source"] != "portal" || got["caller"] != "" || calls.Load() != 1 {
			t.Fatalf("valid mixed goctl bind = %d %s (calls=%d)", status, raw, calls.Load())
		}
		status, raw = callRoute(t, serve, http.MethodPatch, "/v1/reservations/res-2", "tenant-a", `{"room":"R2"}`)
		if status != http.StatusOK || json.Unmarshal(raw, &got) != nil ||
			got["id"] != "res-2" || got["room"] != "R2" || got["source"] != "" || calls.Load() != 2 {
			t.Fatalf("optional field omitted = %d %s (calls=%d)", status, raw, calls.Load())
		}

		before := calls.Load()
		for _, spoof := range []string{
			`{"room":"R1","ID":"other"}`,
			`{"room":"R1","Tenant":"other"}`,
			`{"room":"R1","Caller":"admin"}`,
			`{"room":"R1","embeddedPath":{"ID":"other"}}`,
			`{"room":"R1","embeddedBody":{"room":"R2"}}`,
		} {
			if status, raw := callRoute(t, serve, http.MethodPatch, "/v1/reservations/res-1", "tenant-a", spoof); status != http.StatusBadRequest || calls.Load() != before {
				t.Fatalf("spoof %s got HTTP %d %s (calls=%d)", spoof, status, raw, calls.Load())
			}
		}
	})

	t.Run("IgnoredEmbeddedContext", func(t *testing.T) {
		type callerContext struct {
			Subject string
		}
		type ignoredMixed struct {
			ID            string `path:"id"`
			callerContext `json:"-"`
			Room          string `json:"room"`
		}
		type ignoredBodyless struct {
			ID            string `path:"id"`
			callerContext `json:"-"`
		}
		bindIgnoredMixed := web.Bind[ignoredMixed]()
		bindIgnoredBodyless := web.Bind[ignoredBodyless]()
		serve := mounted(t, nil,
			rest.Route{Method: http.MethodPatch, Path: "/ignored-mixed/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req ignoredMixed
				if bindIgnoredMixed(w, r, 1024, &req) {
					web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room, "subject": req.Subject}, "")
				}
			}},
			rest.Route{Method: http.MethodGet, Path: "/ignored-bodyless/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req ignoredBodyless
				if bindIgnoredBodyless(w, r, 1024, &req) {
					web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "subject": req.Subject}, "")
				}
			}},
		)
		for _, tc := range []struct {
			method, target, body string
			wantStatus           int
			wantSubstr           string
		}{
			{http.MethodPatch, "/ignored-mixed/r1", `{"room":"R1","Subject":"admin"}`, http.StatusBadRequest, ""},
			{http.MethodPatch, "/ignored-mixed/r1", `{"room":"R1"}`, http.StatusOK, `"subject":""`},
			{http.MethodGet, "/ignored-bodyless/r1", `{"Subject":"admin"}`, http.StatusBadRequest, ""},
			{http.MethodGet, "/ignored-bodyless/r1", "", http.StatusOK, `"id":"r1"`},
		} {
			status, raw := callRoute(t, serve, tc.method, tc.target, "", tc.body)
			if status != tc.wantStatus || (tc.wantSubstr != "" && !strings.Contains(string(raw), tc.wantSubstr)) {
				t.Fatalf("%s %s (%s) = HTTP %d %s, want %d %q", tc.method, tc.target, tc.body, status, raw, tc.wantStatus, tc.wantSubstr)
			}
		}
	})

	t.Run("NamedEmbeddedStruct", func(t *testing.T) {
		type Details struct {
			Note string `json:"note"`
		}
		type namedEmbed struct {
			ID      string `path:"id"`
			Details `json:"details"`
		}
		bindNamed := web.Bind[namedEmbed]()
		serve := mounted(t, nil, rest.Route{Method: http.MethodPatch, Path: "/named/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
			var req namedEmbed
			if bindNamed(w, r, 1024, &req) {
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "note": req.Note}, "")
			}
		}})
		if status, raw := callRoute(t, serve, http.MethodPatch, "/named/r1", "", `{"details":{"note":"ok"}}`); status != http.StatusOK || !strings.Contains(string(raw), `"note":"ok"`) {
			t.Fatalf("named embed valid = HTTP %d %s", status, raw)
		}
		if status, raw := callRoute(t, serve, http.MethodPatch, "/named/r1", "", `{"note":"spoof"}`); status != http.StatusBadRequest {
			t.Fatalf("named embed flat spoof = HTTP %d %s, want 400", status, raw)
		}
	})

	t.Run("PointerEmbeddedStruct", func(t *testing.T) {
		type ExportedBody struct {
			Room string `json:"room"`
		}
		type exportedPtrEmbed struct {
			ID string `path:"id"`
			*ExportedBody
		}
		type unexportedPtrEmbed struct {
			ID string `path:"id"`
			*embeddedBody
		}
		bindExportedPtr := web.Bind[exportedPtrEmbed]()
		bindUnexportedPtr := web.Bind[unexportedPtrEmbed]()
		serve := mounted(t, nil,
			rest.Route{Method: http.MethodPatch, Path: "/ptr-ok/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req exportedPtrEmbed
				if bindExportedPtr(w, r, 1024, &req) {
					web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room}, "")
				}
			}},
			rest.Route{Method: http.MethodPatch, Path: "/ptr-unexported/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req unexportedPtrEmbed
				if bindUnexportedPtr(w, r, 1024, &req) {
					web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room}, "")
				}
			}},
		)
		if status, raw := callRoute(t, serve, http.MethodPatch, "/ptr-ok/r1", "", `{"room":"R3"}`); status != http.StatusOK || !strings.Contains(string(raw), `"room":"R3"`) {
			t.Fatalf("exported ptr embed = HTTP %d %s", status, raw)
		}
		if status, raw := callRoute(t, serve, http.MethodPatch, "/ptr-unexported/r1", "", `{"room":"R3"}`); status != http.StatusInternalServerError {
			t.Fatalf("unexported ptr embed = HTTP %d %s, want 500", status, raw)
		}
	})
}
