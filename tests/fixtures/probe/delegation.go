//go:build integration

package probe

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
)

func CheckDelegationProblem(t *testing.T, status int, header http.Header, body []byte, wantStatus int, wantCode string, hidden ...string) {
	t.Helper()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if status != wantStatus || json.Unmarshal(body, &problem) != nil || problem.Status != wantStatus || problem.Code != wantCode ||
		header.Get("Cache-Control") != "no-store" || header.Get("Content-Type") != "application/problem+json" || len(header.Values("Location")) != 0 {
		t.Fatalf("invalid problem response with HTTP %d, want %d %s", status, wantStatus, wantCode)
	}
	for _, secret := range hidden {
		if secret == "" {
			continue
		}
		if bytes.Contains(body, []byte(secret)) {
			t.Fatal("response body exposed a private value")
		}
		for _, values := range header {
			for _, value := range values {
				if strings.Contains(value, secret) {
					t.Fatal("response headers exposed a private value")
				}
			}
		}
	}
}
