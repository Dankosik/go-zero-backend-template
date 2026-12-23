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
		{"PATCH", path + "&units=3", "na", jsonType, `{"value":7}`, false, 200, 0, 1, 7},
		{"PATCH", path + "&units=3", "na", jsonType, `{"Units":9,"value":7}`, false, 400, 0, 0, 0},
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
	Source *string `json:"source,optional"`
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
	t.Run("DecodeRejectsMetadataStructs", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			payload string
			run     func(http.ResponseWriter, *http.Request) bool
		}{
			{"direct", `{"ID":99,"Units":1,"Region":"eu","value":1}`, func(w http.ResponseWriter, r *http.Request) bool {
				var dst change
				return web.Decode(w, r, 256, &dst)
			}},
			{"embedded", `{"ID":"spoofed","Tenant":"other","room":"R1"}`, func(w http.ResponseWriter, r *http.Request) bool {
				var dst goctlMixedRequest
				return web.Decode(w, r, 256, &dst)
			}},
			{"pathOnly", `{"ID":99,"Units":1,"Region":"eu"}`, func(w http.ResponseWriter, r *http.Request) bool {
				var dst lookup
				return web.Decode(w, r, 256, &dst)
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body := strings.NewReader(tc.payload)
				r := httptest.NewRequest(http.MethodPost, "/", body)
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				if tc.run(w, r) {
					t.Fatalf("Decode accepted metadata-bearing struct %s", tc.name)
				}
				checkProblem(t, w, http.StatusInternalServerError, "internal")
				if body.Len() == 0 {
					t.Fatalf("Decode read request body before rejecting metadata struct %s", tc.name)
				}
			})
		}
	})

	t.Run("BindFailsClosedOnNonStructOrNilDst", func(t *testing.T) {
		w := httptest.NewRecorder()
		if web.Bind[int]()(w, httptest.NewRequest(http.MethodGet, "/", http.NoBody), 256, new(int)) {
			t.Fatal("Bind accepted non-struct type")
		}
		checkProblem(t, w, http.StatusInternalServerError, "internal")

		w = httptest.NewRecorder()
		if web.Bind[lookup]()(w, httptest.NewRequest(http.MethodGet, "/", http.NoBody), 256, nil) {
			t.Fatal("Bind accepted nil destination on bodyless struct")
		}
		checkProblem(t, w, http.StatusInternalServerError, "internal")

		w = httptest.NewRecorder()
		if web.Bind[goctlMixedRequest]()(w, request(`{"room":"R1"}`), 256, nil) {
			t.Fatal("Bind accepted nil destination on mixed struct")
		}
		checkProblem(t, w, http.StatusInternalServerError, "internal")
	})

	t.Run("BindEmbeddedGoctlType", func(t *testing.T) {
		bind := web.Bind[goctlMixedRequest]()
		var calls atomic.Int32
		serve := mounted(t, nil, rest.Route{
			Method: http.MethodPatch,
			Path:   "/v1/reservations/:id",
			Handler: func(w http.ResponseWriter, r *http.Request) {
				var req goctlMixedRequest
				if !bind(w, r, 256, &req) {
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
			},
		})
		s := httptest.NewServer(serve)
		defer s.Close()

		send := func(target, tenant, body string) (int, []byte) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPatch, s.URL+target, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			if tenant != "" {
				req.Header.Set("X-Tenant", tenant)
			}
			res, err := s.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			return res.StatusCode, raw
		}

		status, raw := send("/v1/reservations/res-1?id=spoof&room=R9&caller=admin", "tenant-a", `{"room":"R1","source":"portal"}`)
		var got map[string]string
		if status != http.StatusOK || json.Unmarshal(raw, &got) != nil ||
			got["id"] != "res-1" || got["tenant"] != "tenant-a" || got["room"] != "R1" ||
			got["source"] != "portal" || got["caller"] != "" || calls.Load() != 1 {
			t.Fatalf("valid mixed goctl bind = %d %s (calls=%d)", status, raw, calls.Load())
		}

		status, raw = send("/v1/reservations/res-2", "tenant-a", `{"room":"R2"}`)
		if status != http.StatusOK || json.Unmarshal(raw, &got) != nil ||
			got["id"] != "res-2" || got["room"] != "R2" || got["source"] != "" || calls.Load() != 2 {
			t.Fatalf("optional field omitted = %d %s (calls=%d)", status, raw, calls.Load())
		}

		before := calls.Load()
		for _, spoof := range []string{
			`{"room":"R1","ID":"other"}`,
			`{"room":"R1","id":"other"}`,
			`{"room":"R1","Tenant":"other"}`,
			`{"room":"R1","X-Tenant":"other"}`,
			`{"room":"R1","Caller":"admin"}`,
			`{"room":"R1","caller":"admin"}`,
			`{"room":"R1","embeddedPath":{"ID":"other"}}`,
			`{"room":"R1","embeddedBody":{"room":"R2"}}`,
		} {
			status, raw = send("/v1/reservations/res-1", "tenant-a", spoof)
			if status != http.StatusBadRequest || calls.Load() != before {
				t.Fatalf("spoof %s got HTTP %d %s (calls=%d)", spoof, status, raw, calls.Load())
			}
		}
	})

	t.Run("bindRespectsEmbeddedJSONTagsAndPointerSettability", func(t *testing.T) {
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
		type Details struct {
			Note string `json:"note"`
		}
		type namedEmbed struct {
			ID      string `path:"id"`
			Details `json:"details"`
		}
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
		type MetaDetails struct {
			ID   string `path:"id"`
			Note string `json:"note"`
		}
		type namedMetaEmbed struct {
			MetaDetails `json:"details"`
		}

		bindIgnoredMixed := web.Bind[ignoredMixed]()
		bindIgnoredBodyless := web.Bind[ignoredBodyless]()
		bindNamed := web.Bind[namedEmbed]()
		bindExportedPtr := web.Bind[exportedPtrEmbed]()
		bindUnexportedPtr := web.Bind[unexportedPtrEmbed]()
		bindNamedMeta := web.Bind[namedMetaEmbed]()

		serve := mountConfig(t, config(), nil,
			rest.Route{Method: http.MethodPatch, Path: "/ignored-mixed/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req ignoredMixed
				if !bindIgnoredMixed(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room, "subject": req.Subject}, "")
			}},
			rest.Route{Method: http.MethodGet, Path: "/ignored-bodyless/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req ignoredBodyless
				if !bindIgnoredBodyless(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "subject": req.Subject}, "")
			}},
			rest.Route{Method: http.MethodPatch, Path: "/named/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req namedEmbed
				if !bindNamed(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "note": req.Note}, "")
			}},
			rest.Route{Method: http.MethodPatch, Path: "/ptr-ok/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req exportedPtrEmbed
				if !bindExportedPtr(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room}, "")
			}},
			rest.Route{Method: http.MethodPatch, Path: "/ptr-unexported/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req unexportedPtrEmbed
				if !bindUnexportedPtr(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "room": req.Room}, "")
			}},
			rest.Route{Method: http.MethodPatch, Path: "/named-meta/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				var req namedMetaEmbed
				if !bindNamedMeta(w, r, 1024, &req) {
					return
				}
				web.JSON(w, http.StatusOK, map[string]string{"id": req.ID, "note": req.Note}, "")
			}},
		)
		s := httptest.NewServer(serve)
		defer s.Close()

		call := func(method, target, body string) (int, []byte) {
			t.Helper()
			var rdr io.Reader = http.NoBody
			if body != "" {
				rdr = strings.NewReader(body)
			}
			req, err := http.NewRequestWithContext(t.Context(), method, s.URL+target, rdr)
			if err != nil {
				t.Fatal(err)
			}
			if body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			res, err := s.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			return res.StatusCode, raw
		}

		if status, raw := call(http.MethodPatch, "/ignored-mixed/r1", `{"room":"R1","Subject":"admin"}`); status != http.StatusBadRequest {
			t.Fatalf("spoofed json:\"-\" embedded struct got HTTP %d %s, want 400", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/ignored-mixed/r1", `{"room":"R1"}`); status != http.StatusOK || !strings.Contains(string(raw), `"subject":""`) {
			t.Fatalf("valid ignored-mixed got HTTP %d %s", status, raw)
		}
		if status, raw := call(http.MethodGet, "/ignored-bodyless/r1", `{"Subject":"admin"}`); status != http.StatusBadRequest {
			t.Fatalf("bodyless json:\"-\" embed accepted body: HTTP %d %s", status, raw)
		}
		if status, raw := call(http.MethodGet, "/ignored-bodyless/r1", ""); status != http.StatusOK || !strings.Contains(string(raw), `"id":"r1"`) {
			t.Fatalf("valid ignored-bodyless got HTTP %d %s", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/named/r1", `{"details":{"note":"ok"}}`); status != http.StatusOK || !strings.Contains(string(raw), `"note":"ok"`) {
			t.Fatalf("valid named embed got HTTP %d %s", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/named/r1", `{"note":"spoof"}`); status != http.StatusBadRequest {
			t.Fatalf("flattened named embed got HTTP %d %s, want 400", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/ptr-ok/r1", `{"room":"R3"}`); status != http.StatusOK || !strings.Contains(string(raw), `"room":"R3"`) {
			t.Fatalf("exported pointer embed got HTTP %d %s", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/ptr-unexported/r1", `{"room":"R3"}`); status != http.StatusInternalServerError {
			t.Fatalf("unexported pointer embed got HTTP %d %s, want 500", status, raw)
		}
		if status, raw := call(http.MethodPatch, "/named-meta/r1", `{"details":{"note":"ok"}}`); status != http.StatusInternalServerError {
			t.Fatalf("named embed with metadata tag got HTTP %d %s, want 500", status, raw)
		}
	})
}
