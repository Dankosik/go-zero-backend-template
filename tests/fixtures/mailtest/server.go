package mailtest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/tests/fixtures/probe"
)

type Action struct {
	Status             int
	ErrorName          string
	DropAfterAccept    bool
	InvalidJSON200     bool
	RawReply           []byte
	Block              <-chan struct{}
	Started            chan<- struct{}
	accepted           chan<- struct{}
	releaseAfterAccept <-chan struct{}
}

type StoredEmail struct {
	ID             string
	IdempotencyKey string
	From           string
	To             []string
	Subject        string
	Text           string
	HTML           string
	ReplyTo        string
	Headers        map[string]string
	Tags           []resend.Tag
	RawBody        []byte
	BodySHA256     [32]byte
	LastEvent      string
}

type Server struct {
	URL                string
	AccountID          string
	CAFile             string
	APIKeyFile         string
	APIKey             string
	OperatorAPIKeyFile string
	OperatorAPIKey     string

	srv     *httptest.Server
	handler http.Handler

	abortGET atomic.Bool

	mu            sync.Mutex
	apiKey        string
	operatorKey   string
	nextID        func(seq int) string
	rawGETReply   []byte
	calls         int
	callsByKey    map[string]int
	retrieveCalls int
	seq           int
	byKey         map[string]*StoredEmail
	byID          map[string]*StoredEmail
	actions       map[string][]Action
}

func New(apiKey, operatorKey string) *Server {
	s := &Server{
		AccountID:      "test-account",
		APIKey:         apiKey,
		OperatorAPIKey: operatorKey,
		apiKey:         apiKey,
		operatorKey:    operatorKey,
		callsByKey:     make(map[string]int),
		byKey:          make(map[string]*StoredEmail),
		byID:           make(map[string]*StoredEmail),
		actions:        make(map[string][]Action),
	}
	s.handler = s.routes()
	return s
}

func Start(t *testing.T) *Server {
	t.Helper()
	key := string(probe.Password())
	opKey := string(probe.Password())
	s := New(key, opKey)
	s.srv = httptest.NewTestServer(t, s)
	s.srv.StartTLS()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "mail_ca.crt")
	keyPath := filepath.Join(dir, "mail_api_key")
	opKeyPath := filepath.Join(dir, "mail_operator_api_key")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.srv.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte(key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(opKeyPath, []byte(opKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.URL = s.srv.URL
	s.CAFile = caPath
	s.APIKeyFile = keyPath
	s.OperatorAPIKeyFile = opKeyPath
	return s
}

func (s *Server) Close() {
	if s.srv != nil {
		s.srv.Close()
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) Config(from string) resend.Config {
	s.mu.Lock()
	keyFile := s.APIKeyFile
	accountID := s.AccountID
	s.mu.Unlock()
	return resend.Config{
		BaseURL:              s.URL,
		AccountID:            accountID,
		APIKeyFile:           keyFile,
		CAFile:               s.CAFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           2,
	}
}

func (s *Server) OperatorConfig(from string) resend.Config {
	s.mu.Lock()
	keyFile := s.OperatorAPIKeyFile
	accountID := s.AccountID
	s.mu.Unlock()
	return resend.Config{
		BaseURL:              s.URL,
		AccountID:            accountID,
		APIKeyFile:           keyFile,
		CAFile:               s.CAFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (s *Server) RotateAPIKey(t *testing.T) string {
	t.Helper()
	newKey := string(probe.Password())
	path := filepath.Join(t.TempDir(), "mail_api_key_rotated")
	if err := os.WriteFile(path, []byte(newKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.apiKey = newKey
	s.APIKeyFile = path
	s.mu.Unlock()
	return newKey
}

func (s *Server) QueueFor(key string, actions ...Action) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actions[key] = append(s.actions[key], actions...)
}

func (s *Server) HoldNextAccept(key string) (accepted <-chan struct{}, release func()) {
	acc := make(chan struct{})
	rel := make(chan struct{})
	var once sync.Once
	s.QueueFor(key, Action{
		accepted:           acc,
		releaseAfterAccept: rel,
		DropAfterAccept:    true,
	})
	return acc, func() { once.Do(func() { close(rel) }) }
}

func (s *Server) SetAbortGET(abort bool) {
	s.abortGET.Store(abort)
}

func (s *Server) SetRawGETReply(raw []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rawGETReply = bytes.Clone(raw)
}

func (s *Server) SetNextID(fn func(seq int) string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID = fn
}

func (s *Server) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *Server) CallsFor(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.callsByKey[key]
}

func (s *Server) RetrieveCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retrieveCalls
}

func (s *Server) Accepted() []*StoredEmail {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*StoredEmail, 0, len(s.byID))
	for _, m := range s.byID {
		out = append(out, cloneStoredEmail(m))
	}
	return out
}

func (s *Server) ByKey(key string) (*StoredEmail, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.byKey[key]
	if !ok {
		return nil, false
	}
	return cloneStoredEmail(m), true
}

func cloneStoredEmail(m *StoredEmail) *StoredEmail {
	cp := *m
	cp.To = slices.Clone(m.To)
	cp.Headers = maps.Clone(m.Headers)
	cp.Tags = slices.Clone(m.Tags)
	cp.RawBody = bytes.Clone(m.RawBody)
	return &cp
}

func (s *Server) popAction(key string) (Action, bool) {
	if list := s.actions[key]; len(list) > 0 {
		act := list[0]
		s.actions[key] = list[1:]
		return act, true
	}
	return Action{}, false
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /emails/{id}", s.handleRetrieve)
	mux.HandleFunc("POST /emails", s.handleSend)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		expectedKey := s.apiKey
		operatorKey := s.operatorKey
		s.mu.Unlock()
		auth := r.Header.Get("Authorization")
		isWorkerKey := expectedKey != "" && auth == "Bearer "+expectedKey
		isOperatorKey := operatorKey != "" && auth == "Bearer "+operatorKey
		if !isWorkerKey && !isOperatorKey {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"statusCode":401,"name":"missing_api_key"}`))
			return
		}
		if r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"statusCode":403,"name":"validation_error"}`))
			return
		}
		if _, pattern := mux.Handler(r); pattern == "" || r.Method == http.MethodHead {
			if !isWorkerKey {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"statusCode":403,"name":"restricted_api_key"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isWorkerKey && r.Method != http.MethodGet {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"statusCode":403,"name":"restricted_api_key"}`))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) handleRetrieve(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	s.retrieveCalls++
	m, ok := s.byID[id]
	rawReply := bytes.Clone(s.rawGETReply)
	s.mu.Unlock()
	if s.abortGET.Load() {
		abortConn(w)
		return
	}
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"statusCode":404,"name":"not_found"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if len(rawReply) > 0 {
		_, _ = w.Write(rawReply)
		return
	}
	_ = json.MarshalWrite(w, resend.EmailStatus{
		ID:        m.ID,
		MessageID: "<" + m.ID + "@mail.example.test>",
		LastEvent: m.LastEvent,
		CreatedAt: "2026-12-22T00:00:00Z",
		Tags:      m.Tags,
	})
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var body struct {
		From    string            `json:"from"`
		To      []string          `json:"to"`
		Subject string            `json:"subject"`
		Text    string            `json:"text"`
		HTML    string            `json:"html"`
		ReplyTo string            `json:"reply_to"`
		Headers map[string]string `json:"headers"`
		Tags    []resend.Tag      `json:"tags"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || len(body.To) == 0 || body.From == "" {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"statusCode":422,"name":"validation_error"}`))
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" || len(idemKey) > 256 {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"statusCode":400,"name":"invalid_idempotency_key"}`))
		return
	}
	sum := sha256.Sum256(raw)

	s.mu.Lock()
	s.calls++
	s.callsByKey[idemKey]++
	act, hasAct := s.popAction(idemKey)
	s.mu.Unlock()

	if hasAct && act.Started != nil {
		close(act.Started)
	}
	if hasAct && act.Block != nil {
		select {
		case <-act.Block:
		case <-r.Context().Done():
			return
		}
	}
	if hasAct && act.Status != 0 {
		w.WriteHeader(act.Status)
		name := act.ErrorName
		if name == "" {
			name = "application_error"
		}
		_, _ = fmt.Fprintf(w, `{"statusCode":%d,"name":%q}`, act.Status, name)
		return
	}

	s.mu.Lock()
	existing, found := s.byKey[idemKey]
	if found {
		mismatch := existing.BodySHA256 != sum
		id := existing.ID
		s.mu.Unlock()
		if mismatch {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"statusCode":409,"name":"invalid_idempotent_request"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Idempotent-Replayed", "true")
		if hasAct && len(act.RawReply) > 0 {
			_, _ = w.Write(act.RawReply)
			return
		}
		_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
		return
	}
	s.seq++
	id := fmt.Sprintf("resend-msg-%04d", s.seq)
	if s.nextID != nil {
		id = s.nextID(s.seq)
	}
	stored := &StoredEmail{
		ID:             id,
		IdempotencyKey: idemKey,
		From:           body.From,
		To:             body.To,
		Subject:        body.Subject,
		Text:           body.Text,
		HTML:           body.HTML,
		ReplyTo:        body.ReplyTo,
		Headers:        body.Headers,
		Tags:           body.Tags,
		RawBody:        bytes.Clone(raw),
		BodySHA256:     sum,
		LastEvent:      "delivered",
	}
	s.byKey[idemKey] = stored
	s.byID[id] = stored
	s.mu.Unlock()

	if hasAct && act.accepted != nil {
		close(act.accepted)
	}
	if hasAct && act.releaseAfterAccept != nil {
		select {
		case <-act.releaseAfterAccept:
		case <-r.Context().Done():
		}
	}
	if hasAct && act.DropAfterAccept {
		abortConn(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if hasAct && len(act.RawReply) > 0 {
		_, _ = w.Write(act.RawReply)
		return
	}
	if hasAct && act.InvalidJSON200 {
		_, _ = w.Write([]byte(`{"id":""}`))
		return
	}
	_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
}

func abortConn(w http.ResponseWriter) {
	if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = conn.Close()
		return
	}
	panic(http.ErrAbortHandler)
}
