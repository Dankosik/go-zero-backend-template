//go:build keycloak

package keycloak_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
)

type realmKeys struct {
	Active map[string]string `json:"active"`
	Keys   []struct {
		Kid        string `json:"kid"`
		ProviderID string `json:"providerId"`
	} `json:"keys"`
}

func pollUntil(t *testing.T, timeout time.Duration, label string, checkFn func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	pending := errors.New(label)
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if checkFn(ctx) {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("timed out waiting for %s: %v", label, err)
	}
}

func (k *realm) rotation(t *testing.T, drv *browserDriver, apps []*replica, first *pair, logout string, expires time.Time) {
	var keys realmKeys
	k.api(t, "GET", "/p15/keys", nil, &keys)
	oldKid := keys.Active["RS256"]
	old := ""
	for _, key := range keys.Keys {
		if key.Kid == oldKid {
			old = key.ProviderID
		}
	}
	if old == "" {
		t.Fatal("missing active signing component")
	}
	nonce := *k.nonce.Load()
	known := func(app *replica, want error) {
		t.Helper()
		_, idErr := browser.VerifyLoginID(t.Context(), app.trust, first.ID, browser.IDBinding{
			ClientID: clientA, Nonce: nonce, AccessToken: first.Access,
		})
		_, logoutErr := browser.VerifyLogout(t.Context(), app.trust, logout, clientA)
		if !errors.Is(idErr, want) || !errors.Is(logoutErr, want) {
			t.Fatalf("unexpected ID or logout trust after rotation (want %v)", want)
		}
	}
	for _, app := range apps {
		app.bearer(t, first.Access, 204)
		known(app, nil)
	}
	k.api(t, "POST", "/p15/components", object{
		"name": "replacement", "parentId": "p15", "providerId": "rsa-generated", "providerType": "org.keycloak.keys.KeyProvider",
		"config": map[string][]string{"priority": {"200"}, "algorithm": {"RS256"}, "keySize": {"2048"}, "enabled": {"true"}, "active": {"true"}},
	}, nil)
	pollUntil(t, 3*time.Second, "replacement RS256 key activation", func(context.Context) bool {
		var current realmKeys
		k.api(t, "GET", "/p15/keys", nil, &current)
		return current.Active["RS256"] != "" && current.Active["RS256"] != oldKid
	})
	beforeFetches := k.jwksFetches.Load()
	pollUntil(t, 3*time.Second, "replica 1 JWKS refresh after key addition", func(ctx context.Context) bool {
		return apps[1].trust.Ready(ctx) == nil && k.jwksFetches.Load() > beforeFetches
	})
	drv.silentLogin(t, 0)
	next := k.tokens.Load()
	k.outage.Store(true)
	apps[0].bearer(t, next.Access, 503)
	pollUntil(t, 3*time.Second, "replica 0 snapshot expiry during JWKS outage", func(context.Context) bool {
		return apps[0].bearerCode(t, first.Access) == http.StatusServiceUnavailable
	})
	k.outage.Store(false)
	pollUntil(t, 3*time.Second, "JWKS recovery across both replicas", func(context.Context) bool {
		for _, app := range apps {
			if app.bearerCode(t, next.Access) != http.StatusNoContent || app.bearerCode(t, first.Access) != http.StatusNoContent {
				return false
			}
		}
		return true
	})
	for _, app := range apps {
		known(app, nil)
	}
	k.api(t, "DELETE", "/p15/components/"+old, nil, nil)
	pollUntil(t, 3*time.Second, "retired signing key rejection across both replicas", func(context.Context) bool {
		for _, app := range apps {
			if app.bearerCode(t, next.Access) != http.StatusNoContent || app.bearerCode(t, first.Access) != http.StatusUnauthorized {
				return false
			}
		}
		return true
	})
	for _, app := range apps {
		known(app, identity.ErrInvalid)
	}
	if !time.Now().Before(expires) {
		t.Fatal("retirement check overlapped token expiry")
	}
	t.Log("Real key overlap, JWKS outage and retirement verified across both replicas and all three token profiles.")
}
