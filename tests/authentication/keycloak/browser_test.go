//go:build keycloak

package keycloak_test

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

type chrome func(device, action, arg string) map[string]string

func open(t *testing.T, k *realm, account string) chrome {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, "uv", "run", "--with", "playwright==1.56.0", "python", "-E", "browser.py")
	input, err := cmd.StdinPipe()
	check(t, err)
	output, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	t.Cleanup(func() {
		_ = input.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("browser exit: %v", err)
		}
	})
	send, recv := jsontext.NewEncoder(input), jsontext.NewDecoder(output)
	check(t, json.MarshalEncode(send, object{"origin": k.origin, "provider": k.URL, "pin": k.pin, "password": k.password, "account": account}))
	var ready struct {
		Version string `json:"version"`
	}
	check(t, json.UnmarshalDecode(recv, &ready))
	t.Log("Chrome", ready.Version)
	return func(device, action, arg string) map[string]string {
		t.Helper()
		check(t, json.MarshalEncode(send, []string{device, action, arg}))
		var reply map[string]string
		check(t, json.UnmarshalDecode(recv, &reply))
		if failure := reply["failure"]; failure != "" {
			t.Fatalf("Chrome %s: %s", action, failure)
		}
		return reply
	}
}

func (k *realm) other(t *testing.T, run chrome, signedIn bool) *pair {
	cfg := oauth2.Config{
		ClientID: clientB, ClientSecret: k.secret[clientB], RedirectURL: k.origin + "/other", Scopes: []string{"openid", "read"},
		Endpoint: oauth2.Endpoint{AuthURL: k.URL + oidcPath + "/auth", TokenURL: k.URL + oidcPath + "/token", AuthStyle: oauth2.AuthStyleInHeader},
	}
	state, verifier := rand.Text(), oauth2.GenerateVerifier()
	address := cfg.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("prompt", "none"))
	result := run("0", "other", address)
	if result["state"] != state {
		t.Fatal("wrong state for second client")
	}
	if !signedIn {
		if result["error"] != "login_required" {
			t.Fatal("silent sign-in still possible after SSO logout")
		}
		return nil
	}
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, k.Client())
	token, err := cfg.Exchange(ctx, result["code"], oauth2.VerifierOption(verifier))
	check(t, err)
	return &pair{Access: token.AccessToken, Refresh: token.RefreshToken}
}

func (k *realm) refresh(t *testing.T, client string, token *pair, valid bool) *pair {
	data := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {token.Refresh}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, k.URL+oidcPath+"/token", strings.NewReader(data.Encode()))
	check(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(client, k.secret[client])
	res, err := k.Client().Do(req)
	check(t, err)
	defer res.Body.Close()
	var p pair
	check(t, json.UnmarshalRead(res.Body, &p))
	if valid {
		if res.StatusCode != http.StatusOK || p.Access == "" || p.Refresh == "" || p.Refresh == token.Refresh {
			t.Fatalf("expected refresh rotation, HTTP %d", res.StatusCode)
		}
	} else if res.StatusCode != http.StatusBadRequest || p.Error != "invalid_grant" {
		t.Fatalf("expected invalid_grant, HTTP %d", res.StatusCode)
	}
	return &p
}
