package mailtest

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/tests/fixtures/internal/providerstub"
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

	creds   *providerstub.Credentials
	srv     *httptest.Server
	handler http.Handler

	abortGET atomic.Bool

	mu            sync.Mutex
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
		creds:          providerstub.NewCredentials(apiKey, operatorKey),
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
	s.srv, s.CAFile, s.APIKeyFile, s.OperatorAPIKeyFile = providerstub.StartTLS(t, "mail", s, s.creds)
	s.URL = s.srv.URL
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

func (s *Server) CurrentAPIKey() string {
	return s.creds.CurrentAPIKey()
}

func (s *Server) CurrentAPIKeyFile() string {
	return s.creds.CurrentAPIKeyFile()
}

func (s *Server) Config(from string) resend.Config {
	return resend.Config{
		BaseURL:              s.URL,
		AccountID:            s.AccountID,
		APIKeyFile:           s.creds.CurrentAPIKeyFile(),
		CAFile:               s.CAFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           2,
	}
}

func (s *Server) OperatorConfig(from string) resend.Config {
	return resend.Config{
		BaseURL:              s.URL,
		AccountID:            s.AccountID,
		APIKeyFile:           s.OperatorAPIKeyFile,
		CAFile:               s.CAFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (s *Server) RotateAPIKey(t *testing.T) string {
	t.Helper()
	return s.creds.RotateAPIKey(t)
}

func (s *Server) QueueFor(key string, actions ...Action) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actions[key] = append(s.actions[key], actions...)
}

func (s *Server) HoldNextAccept(key string) (accepted <-chan struct{}, release func()) {
	acc := make(chan struct{})
	rel := make(chan struct{})
	s.QueueFor(key, Action{
		accepted:           acc,
		releaseAfterAccept: rel,
		DropAfterAccept:    true,
	})
	return acc, sync.OnceFunc(func() { close(rel) })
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

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /emails/{id}", s.handleRetrieve)
	mux.HandleFunc("POST /emails", s.handleSend)
	return s.creds.AuthMiddleware(mux, providerstub.AuthResponses{
		Unauthorized:     `{"statusCode":401,"name":"missing_api_key"}`,
		MissingUserAgent: `{"statusCode":403,"name":"validation_error"}`,
		RestrictedAPIKey: `{"statusCode":403,"name":"restricted_api_key"}`,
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
		providerstub.AbortConn(w)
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
	act, hasAct := providerstub.PopAction(s.actions, idemKey)
	s.mu.Unlock()

	if hasAct && act.Started != nil {
		close(act.Started)
	}
	if hasAct && act.Block != nil {
		select {
		case <-act.Block:
		case <-r.Context().Done():
			panic(http.ErrAbortHandler)
		}
	}
	if hasAct && act.Status != 0 {
		w.WriteHeader(act.Status)
		_, _ = fmt.Fprintf(w, `{"statusCode":%d,"name":%q}`, act.Status, cmp.Or(act.ErrorName, "application_error"))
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
		finishSendReply(w, r, id, true, act, hasAct)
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

	finishSendReply(w, r, id, false, act, hasAct)
}

func finishSendReply(w http.ResponseWriter, r *http.Request, id string, replayed bool, act Action, hasAct bool) {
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
		providerstub.AbortConn(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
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
