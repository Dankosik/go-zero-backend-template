package providerstub

import (
	"cmp"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"example.com/backend/tests/fixtures/probe"
)

type AuthResponses struct {
	Unauthorized     string
	MissingUserAgent string
	RestrictedAPIKey string
}

type Credentials struct {
	mu          sync.Mutex
	dir         string
	prefix      string
	apiKey      string
	apiKeyFile  string
	operatorKey string
	rotations   int
}

func NewCredentials(apiKey, operatorKey string) *Credentials {
	return &Credentials{
		apiKey:      apiKey,
		operatorKey: operatorKey,
	}
}

func StartTLS(t *testing.T, prefix string, handler http.Handler, creds *Credentials) (srv *httptest.Server, caFile, apiKeyFile, opKeyFile string) {
	t.Helper()
	srv = httptest.NewTestServer(t, handler)
	srv.StartTLS()
	dir := t.TempDir()
	caFile = filepath.Join(dir, prefix+"_ca.crt")
	apiKeyFile = filepath.Join(dir, prefix+"_api_key")
	opKeyFile = filepath.Join(dir, prefix+"_operator_api_key")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	creds.mu.Lock()
	apiKey := creds.apiKey
	opKey := creds.operatorKey
	creds.dir = dir
	creds.prefix = prefix
	creds.apiKeyFile = apiKeyFile
	creds.mu.Unlock()
	if err := os.WriteFile(apiKeyFile, []byte(apiKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(opKeyFile, []byte(opKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, caFile, apiKeyFile, opKeyFile
}

func (c *Credentials) RotateAPIKey(t *testing.T) string {
	t.Helper()
	newKey := string(probe.Password())
	c.mu.Lock()
	if c.dir == "" {
		c.dir = t.TempDir()
	}
	prefix := cmp.Or(c.prefix, "provider")
	c.rotations++
	path := filepath.Join(c.dir, fmt.Sprintf("%s_api_key_rotated_%d", prefix, c.rotations))
	c.mu.Unlock()
	if err := os.WriteFile(path, []byte(newKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.apiKey = newKey
	c.apiKeyFile = path
	c.mu.Unlock()
	return newKey
}

func (c *Credentials) CurrentAPIKey() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.apiKey
}

func (c *Credentials) CurrentAPIKeyFile() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.apiKeyFile
}

func (c *Credentials) AuthMiddleware(mux *http.ServeMux, resp AuthResponses) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		expectedKey := c.apiKey
		operatorKey := c.operatorKey
		c.mu.Unlock()

		auth := r.Header.Get("Authorization")
		isWorkerKey := expectedKey != "" && auth == "Bearer "+expectedKey
		isOperatorKey := operatorKey != "" && auth == "Bearer "+operatorKey
		if !isWorkerKey && !isOperatorKey {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(resp.Unauthorized))
			return
		}
		if r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(resp.MissingUserAgent))
			return
		}
		if _, pattern := mux.Handler(r); pattern == "" || r.Method == http.MethodHead {
			if !isWorkerKey {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(resp.RestrictedAPIKey))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isWorkerKey && r.Method != http.MethodGet {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(resp.RestrictedAPIKey))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func PopAction[T any](actions map[string][]T, key string) (T, bool) {
	list := actions[key]
	if len(list) == 0 {
		var zero T
		return zero, false
	}
	act := list[0]
	if len(list) == 1 {
		delete(actions, key)
	} else {
		actions[key] = list[1:]
	}
	return act, true
}

func AbortConn(w http.ResponseWriter) {
	if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = conn.Close()
		return
	}
	panic(http.ErrAbortHandler)
}
