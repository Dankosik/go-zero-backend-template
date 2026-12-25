//go:build keycloak

package keycloak_test

import (
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/bearer"
)

func (k *realm) rotation(t *testing.T, run chrome, apps []replica, first *pair, logout string, expires time.Time) {
	var keys struct {
		Active map[string]string `json:"active"`
		Keys   []struct {
			Kid        string `json:"kid"`
			ProviderID string `json:"providerId"`
		} `json:"keys"`
	}
	k.api(t, "GET", "/p15/keys", nil, &keys)
	old := ""
	for _, key := range keys.Keys {
		if key.Kid == keys.Active["RS256"] {
			old = key.ProviderID
		}
	}
	if old == "" {
		t.Fatal("missing active signing component")
	}
	nonce := *k.nonce.Load()
	known := func(app replica, want error) {
		t.Helper()
		_, idErr := app.trust.VerifyLoginID(t.Context(), first.ID, identity.IDBinding{
			ClientID: clientA, Nonce: nonce, AccessToken: first.Access,
		})
		_, logoutErr := app.trust.VerifyLogout(t.Context(), logout, clientA)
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
	time.Sleep(snapshotInterval)
	run("0", "silent", "")
	next := k.tokens.Load()
	k.outage.Store(true)
	apps[0].bearer(t, next.Access, 503)
	time.Sleep(snapshotAge)
	apps[0].bearer(t, first.Access, 503)
	k.outage.Store(false)
	time.Sleep(snapshotInterval)
	for _, app := range apps {
		app.bearer(t, next.Access, 204)
		app.bearer(t, first.Access, 204)
		known(app, nil)
	}
	k.api(t, "DELETE", "/p15/components/"+old, nil, nil)
	time.Sleep(snapshotInterval)
	for _, app := range apps {
		app.bearer(t, next.Access, 204)
		app.bearer(t, first.Access, 401)
		known(app, identity.ErrInvalid)
	}
	if !time.Now().Before(expires) {
		t.Fatal("retirement check overlapped token expiry")
	}
	t.Log("Real key overlap, JWKS outage and retirement verified across both replicas and all three token profiles.")
}
