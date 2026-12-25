package handler_test

import (
	"encoding/json/v2"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"uuid"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/messaging/orders/internal/handler"
)

func TestDraftRequiresBuyerScope(t *testing.T) {
	for _, tc := range []struct {
		buyer  handler.Buyer
		status int
	}{
		{handler.Buyer{PrincipalID: uuid.New(), CanOrder: func(uuid.UUID) bool { return true }}, http.StatusUnauthorized},
		{handler.Buyer{TenantID: uuid.New(), CanOrder: func(uuid.UUID) bool { return true }}, http.StatusUnauthorized},
		{handler.Buyer{TenantID: uuid.New(), PrincipalID: uuid.New()}, http.StatusForbidden},
	} {
		server, err := rest.NewServer(rest.RestConf{})
		if err != nil {
			t.Fatal(err)
		}
		handler.Register(server, nil, 4096, func(*http.Request) handler.Buyer { return tc.buyer })
		router, err := rest.NewServerless(server)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		router.Serve(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/drafts", nil))
		if w.Code != tc.status {
			t.Errorf("status %d, want %d", w.Code, tc.status)
		}
	}
}

func TestCreateDraftValidation(t *testing.T) {
	const productID = "00000000-0000-4000-8000-000000000001"
	const validKey = `"30000000-0000-4000-8000-000000000001"`
	const validBody = `{"productId":"` + productID + `","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	validBuyer := handler.Buyer{
		TenantID:    uuid.MustParse("10000000-0000-4000-8000-000000000001"),
		PrincipalID: uuid.MustParse("20000000-0000-4000-8000-000000000009"),
		CanOrder:    func(id uuid.UUID) bool { return id.String() == productID },
	}
	server, err := rest.NewServer(rest.RestConf{})
	if err != nil {
		t.Fatal(err)
	}
	handler.Register(server, nil, 4096, func(*http.Request) handler.Buyer { return validBuyer })
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		keys   []string
		ctype  string
		body   string
		unread bool
		status int
		code   string
	}{
		{
			name:   "missing_key",
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "unquoted_key",
			keys:   []string{strings.Trim(validKey, `"`)},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "wrong_media_type",
			keys:   []string{validKey},
			ctype:  "text/plain",
			body:   validBody,
			status: http.StatusUnsupportedMediaType,
			code:   "unsupported_media_type",
		},
		{
			name:   "oversized_body",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody + strings.Repeat(" ", 4096),
			status: http.StatusRequestEntityTooLarge,
			code:   "too_large",
		},
		{
			name:   "invalid_product_id",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, productID, "not-a-uuid", 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "nil_product_id",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, productID, "00000000-0000-0000-0000-000000000000", 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "noncanonical_product_id",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, productID, "00000000-0000-4000-8000-00000000000A", 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "zero_quantity",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"quantity":1`, `"quantity":0`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "negative_quantity",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"quantity":1`, `"quantity":-1`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "missing_amount",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"amountMinor":100,`, "", 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "null_amount",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"amountMinor":100`, `"amountMinor":null`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "negative_amount",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"amountMinor":100`, `"amountMinor":-1`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "non_usd_currency",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"currency":"USD"`, `"currency":"EUR"`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "zero_offer_revision",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, `"offerRevision":7`, `"offerRevision":0`, 1),
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "unauthorized_product",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   strings.Replace(validBody, productID, "00000000-0000-4000-8000-000000000002", 1),
			status: http.StatusForbidden,
			code:   "forbidden",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := strings.NewReader(tc.body)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/drafts", reader)
			r.Header.Set("Content-Type", tc.ctype)
			for _, k := range tc.keys {
				r.Header.Add("Idempotency-Key", k)
			}
			w := httptest.NewRecorder()
			router.Serve(w, r)
			var p struct {
				Code string `json:"code"`
			}
			if w.Code != tc.status || w.Header().Get("Content-Type") != "application/problem+json" ||
				json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != tc.code {
				t.Fatalf("got %d %s, want %d %s", w.Code, w.Body.String(), tc.status, tc.code)
			}
			if tc.unread && reader.Len() != len(tc.body) {
				t.Fatal("rejected request read body")
			}
		})
	}
}

func TestCancelAccessAndValidation(t *testing.T) {
	const draftID = "20000000-0000-4000-8000-0000000000ab"
	const validKey = `"30000000-0000-4000-8000-000000000001"`
	const validBody = `{"expectedRevision":1}`
	validBuyer := handler.Buyer{
		TenantID:    uuid.MustParse("10000000-0000-4000-8000-000000000001"),
		PrincipalID: uuid.MustParse("20000000-0000-4000-8000-000000000009"),
		CanOrder:    func(uuid.UUID) bool { return true },
	}
	serve := func(buyer handler.Buyer) http.HandlerFunc {
		server, err := rest.NewServer(rest.RestConf{})
		if err != nil {
			t.Fatal(err)
		}
		handler.Register(server, nil, 4096, func(*http.Request) handler.Buyer { return buyer })
		router, err := rest.NewServerless(server)
		if err != nil {
			t.Fatal(err)
		}
		return router.Serve
	}
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantStatus int, wantCode string) {
		t.Helper()
		var p struct {
			Code string `json:"code"`
		}
		if w.Code != wantStatus || w.Header().Get("Content-Type") != "application/problem+json" ||
			json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != wantCode {
			t.Fatalf("got %d %s, want %d %s", w.Code, w.Body.String(), wantStatus, wantCode)
		}
	}
	for _, tc := range []struct {
		name   string
		buyer  handler.Buyer
		path   string
		keys   []string
		ctype  string
		body   string
		unread bool
		status int
		code   string
	}{
		{
			name:   "missing_tenant",
			buyer:  handler.Buyer{PrincipalID: validBuyer.PrincipalID, CanOrder: validBuyer.CanOrder},
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusUnauthorized,
			code:   "unauthorized",
		},
		{
			name:   "missing_principal",
			buyer:  handler.Buyer{TenantID: validBuyer.TenantID, CanOrder: validBuyer.CanOrder},
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusUnauthorized,
			code:   "unauthorized",
		},
		{
			name:   "missing_grant",
			buyer:  handler.Buyer{TenantID: validBuyer.TenantID, PrincipalID: validBuyer.PrincipalID},
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusForbidden,
			code:   "forbidden",
		},
		{
			name:   "missing_key",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "unquoted_key",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{strings.Trim(validKey, `"`)},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "unexpected_query",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel?extra=1",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "bare_query",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel?",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			unread: true,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "wrong_media_type",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "text/plain",
			body:   validBody,
			status: http.StatusUnsupportedMediaType,
			code:   "unsupported_media_type",
		},
		{
			name:   "oversized_body",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":1}` + strings.Repeat(" ", 4096),
			status: http.StatusRequestEntityTooLarge,
			code:   "too_large",
		},
		{
			name:   "unknown_field",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":1,"draftId":"` + draftID + `"}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "duplicate_field",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":1,"expectedRevision":1}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "missing_revision",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "zero_revision",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":0}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "negative_revision",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":-1}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "max_int64_revision",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + draftID + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   `{"expectedRevision":` + strconv.FormatInt(math.MaxInt64, 10) + `}`,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "nil_draft_id",
			buyer:  validBuyer,
			path:   "/v1/drafts/00000000-0000-0000-0000-000000000000/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
		{
			name:   "noncanonical_draft_id",
			buyer:  validBuyer,
			path:   "/v1/drafts/" + strings.ToUpper(draftID) + "/cancel",
			keys:   []string{validKey},
			ctype:  "application/json",
			body:   validBody,
			status: http.StatusBadRequest,
			code:   "invalid_request",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := strings.NewReader(tc.body)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, reader)
			if tc.ctype != "" {
				r.Header.Set("Content-Type", tc.ctype)
			}
			for _, k := range tc.keys {
				r.Header.Add("Idempotency-Key", k)
			}
			w := httptest.NewRecorder()
			serve(tc.buyer)(w, r)
			checkProblem(t, w, tc.status, tc.code)
			if tc.unread && reader.Len() != len(tc.body) {
				t.Fatal("rejected request read body")
			}
		})
	}
}
