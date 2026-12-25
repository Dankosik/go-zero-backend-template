//go:build keycloak

package keycloak_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
)

const (
	image    = "quay.io/keycloak/keycloak@sha256:d4b6ba7b426d96b94d4b47d631d6eaa435c86a4857785491522aec92c51bc222"
	oidcPath = "/realms/p15/protocol/openid-connect"
	clientA  = "invitations-web"
	clientB  = "other-web"
)

type object = map[string]any

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("fixture failed (%T)", err)
	}
}

func command(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), name, args...).Output()
	if err != nil {
		t.Fatalf("%s %s failed: %v", name, strings.Join(args, " "), err)
	}
	return strings.TrimSpace(string(out))
}

type pair struct {
	Access  string `json:"access_token"`
	Refresh string `json:"refresh_token"`
	ID      string `json:"id_token"`
	Error   string `json:"error"`
}

type pause struct {
	received chan struct{}
	release  chan struct{}
	aborted  atomic.Bool
}

type realm struct {
	*httptest.Server
	roots                        *x509.CertPool
	pin, origin, admin, password string
	secret                       map[string]string
	tokens                       atomic.Pointer[pair]
	nonce                        atomic.Pointer[string]
	hold                         atomic.Pointer[pause]
	outage                       atomic.Bool
	jwksFetches                  atomic.Int64
}

func (k *realm) capture(res *http.Response) error {
	if res.Request.URL.Path == oidcPath+"/certs" && res.StatusCode == http.StatusOK {
		k.jwksFetches.Add(1)
		return nil
	}
	if res.Request.URL.Path != oidcPath+"/token" || res.StatusCode != http.StatusOK {
		return nil
	}
	data, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		return err
	}
	res.Body = io.NopCloser(bytes.NewReader(data))
	var p pair
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	k.tokens.Store(&p)
	if gate := k.hold.Swap(nil); gate != nil {
		close(gate.received)
		select {
		case <-gate.release:
		case <-res.Request.Context().Done():
		}
		if err := res.Request.Context().Err(); err != nil {
			gate.aborted.Store(true)
			return err
		}
	}
	return nil
}

func start(t *testing.T, app http.Handler) *realm {
	if !strings.HasPrefix(command(t, "docker", "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"), "unix://") {
		t.Fatal("requires local Docker")
	}
	dir := t.TempDir()
	cert, key := dir+"/cert.pem", dir+"/key.pem"
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	check(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "host.docker.internal"},
		DNSNames:              []string{"host.docker.internal"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	check(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	check(t, err)
	check(t, os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o644))
	check(t, os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	leaf, err := tls.LoadX509KeyPair(cert, key)
	check(t, err)
	k := &realm{roots: x509.NewCertPool(), password: rand.Text(), secret: map[string]string{clientA: rand.Text(), clientB: rand.Text()}}
	k.roots.AddCert(leaf.Leaf)
	digest := sha256.Sum256(leaf.Leaf.RawSubjectPublicKeyInfo)
	k.pin = base64.StdEncoding.EncodeToString(digest[:])
	mux := http.NewServeMux()
	mux.Handle("host.docker.internal/", app)
	k.Server = httptest.NewTestServer(t, mux)
	k.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}}
	k.StartTLS()
	k.origin = strings.Replace(k.URL, "127.0.0.1", "host.docker.internal", 1)
	adminPass := rand.Text()
	cmd := exec.CommandContext(t.Context(), "docker", "run", "-d", "--rm", "-p", "127.0.0.1::8080",
		"--mount", "type=bind,src="+cert+",dst=/tmp/ca.pem,readonly", "-e", "KC_BOOTSTRAP_ADMIN_USERNAME=admin", "-e", "KC_BOOTSTRAP_ADMIN_PASSWORD",
		image, "start-dev", "--hostname="+k.URL, "--proxy-headers=xforwarded", "--truststore-paths=/tmp/ca.pem")
	cmd.Env = append(os.Environ(), "KC_BOOTSTRAP_ADMIN_PASSWORD="+adminPass)
	data, err := cmd.Output()
	check(t, err)
	container := strings.TrimSpace(string(data))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		if exec.CommandContext(ctx, "docker", "rm", "-f", container).Run() != nil {
			t.Error("could not remove Keycloak")
		}
	})
	address := command(t, "docker", "port", container, "8080/tcp")
	if !strings.HasPrefix(address, "127.0.0.1:") {
		t.Fatal("expected a loopback port")
	}
	backend := &url.URL{Scheme: "http", Host: address}
	proxy := &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) {
		p.SetURL(backend)
		p.SetXForwarded()
		p.Out.Header.Del("Accept-Encoding")
	}, ModifyResponse: k.capture}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == oidcPath+"/auth" && r.URL.Query().Get("client_id") == clientA {
			nonce := r.URL.Query().Get("nonce")
			k.nonce.Store(&nonce)
		}
		if k.outage.Load() && r.URL.Path == oidcPath+"/certs" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	})
	client := http.Client{Timeout: 2 * time.Second}
	readyCtx, readyCancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer readyCancel()
	pending := errors.New("Keycloak not ready")
	_, err = backoff.Retry(readyCtx, func() (struct{}, error) {
		req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, backend.String()+"/realms/master", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		res, err := client.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		_ = res.Body.Close()
		if res.StatusCode == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(250*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("Keycloak did not become ready")
	}
	k.Client().Timeout = 10 * time.Second
	res, err := k.Client().PostForm(k.URL+"/realms/master/protocol/openid-connect/token",
		url.Values{"username": {"admin"}, "password": {adminPass}, "grant_type": {"password"}, "client_id": {"admin-cli"}})
	check(t, err)
	defer res.Body.Close()
	var token pair
	check(t, json.UnmarshalRead(res.Body, &token))
	if token.Access == "" {
		t.Fatalf("Keycloak bootstrap HTTP %d", res.StatusCode)
	}
	k.admin = token.Access
	return k
}

func (k *realm) api(t *testing.T, method, path string, body, result any) {
	t.Helper()
	var reqBody io.Reader = http.NoBody
	if body != nil {
		data, err := json.Marshal(body)
		check(t, err)
		reqBody = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, k.URL+"/admin/realms"+path, reqBody)
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+k.admin)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := k.Client().Do(req)
	check(t, err)
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		t.Fatalf("Keycloak admin %s HTTP %d", method, res.StatusCode)
	}
	if result != nil {
		check(t, json.UnmarshalRead(res.Body, result))
	}
}

func (k *realm) provision(t *testing.T) string {
	k.api(t, "POST", "", object{
		"id": "p15", "realm": "p15", "enabled": true, "accessTokenLifespan": 16, "revokeRefreshToken": true, "refreshTokenMaxReuse": 0,
		"users": []object{{
			"username": "alex", "enabled": true, "email": "alex@example.test", "emailVerified": true, "firstName": "Alex", "lastName": "Test",
			"credentials": []object{{"type": "password", "value": k.password, "temporary": false}},
		}},
	}, nil)
	k.api(t, "POST", "/p15/client-scopes", object{"name": "read", "protocol": "openid-connect", "attributes": object{"include.in.token.scope": "true"}}, nil)
	for client, secret := range k.secret {
		attrs := object{
			"pkce.code.challenge.method": "S256", "access.token.header.type.rfc9068": "true",
			"post.logout.redirect.uris": k.origin + "/auth/signed-out",
		}
		callback, audience := "/other", "other-api"
		if client == clientA {
			attrs["backchannel.logout.url"] = k.origin + "/auth/backchannel-logout"
			attrs["backchannel.logout.session.required"] = "true"
			callback, audience = "/auth/callback", "invitations-api"
		}
		k.api(t, "POST", "/p15/clients", object{
			"clientId": client, "secret": secret, "enabled": true, "protocol": "openid-connect",
			"publicClient": false, "standardFlowEnabled": true, "implicitFlowEnabled": false, "directAccessGrantsEnabled": false,
			"serviceAccountsEnabled": false, "fullScopeAllowed": false, "frontchannelLogout": false,
			"redirectUris": []string{k.origin + callback}, "attributes": attrs,
			"defaultClientScopes": []string{"basic", "read"}, "optionalClientScopes": []string{},
			"protocolMappers": []object{
				{
					"name": "audience", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
					"config": object{"included.custom.audience": audience, "access.token.claim": "true", "id.token.claim": "false"},
				},
				{
					"name": "client_id", "protocol": "openid-connect", "protocolMapper": "oidc-hardcoded-claim-mapper",
					"config": object{"claim.name": "client_id", "claim.value": client, "jsonType.label": "String", "access.token.claim": "true", "id.token.claim": "false"},
				},
			},
		}, nil)
	}
	var users []struct {
		ID string `json:"id"`
	}
	k.api(t, "GET", "/p15/users?username=alex&exact=true", nil, &users)
	if len(users) != 1 || users[0].ID == "" {
		t.Fatal("missing test subject")
	}
	return users[0].ID
}
