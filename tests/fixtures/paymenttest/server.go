package paymenttest

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/tests/fixtures/probe"
)

//go:embed schema.sql
var SchemaSQL string

type ChargeAction struct {
	Status               int
	ErrorCode            string
	ChargeID             string
	Processing           bool
	DeclineCode          string
	VisibleDelay         time.Duration
	DelayAfterCommit     time.Duration
	DropAfterCommit      bool
	RawReply             string
	HoldCommittedAttempt chan<- string
	Started              chan<- struct{}
	Committed            chan<- struct{}
	Block                <-chan struct{}
}

type InquiryAction struct {
	HoldUntilDisconnect chan<- struct{}
	RawReply            string
	Status              int
	ErrorCode           string
	MismatchAmount      bool
}

type StoredCharge struct {
	ID             string
	MerchantRef    string
	ReservationRef string
	AmountMinor    int64
	Currency       string
	Status         string
	DeclineCode    string
	SettledAt      *time.Time
}

type Server struct {
	URL                string
	AccountID          string
	CAFile             string
	APIKeyFile         string
	APIKey             string
	OperatorAPIKeyFile string
	OperatorAPIKey     string

	pool *pgxpool.Pool
	srv  *httptest.Server

	mu             sync.Mutex
	apiKey         string
	operatorKey    string
	idempotencyTTL time.Duration
	inFlight       map[string]struct{}
	chargeActions  map[string][]ChargeAction
	inquiryActions map[string][]InquiryAction
}

func Provision(ctx context.Context, admin *pgx.Conn) error {
	_, err := admin.Exec(ctx, SchemaSQL)
	return err
}

func Start(t *testing.T, pool *pgxpool.Pool) *Server {
	t.Helper()
	key := string(probe.Password())
	opKey := string(probe.Password())
	s := &Server{
		AccountID:      "merchant-test-01",
		APIKey:         key,
		OperatorAPIKey: opKey,
		pool:           pool,
		apiKey:         key,
		operatorKey:    opKey,
		idempotencyTTL: 24 * time.Hour,
		inFlight:       make(map[string]struct{}),
		chargeActions:  make(map[string][]ChargeAction),
		inquiryActions: make(map[string][]InquiryAction),
	}
	s.srv = httptest.NewTLSServer(s.routes())
	t.Cleanup(s.srv.Close)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "payment_ca.crt")
	keyPath := filepath.Join(dir, "payment_api_key")
	opKeyPath := filepath.Join(dir, "payment_operator_api_key")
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

func (s *Server) Config() httpprovider.Config {
	s.mu.Lock()
	keyFile := s.APIKeyFile
	accountID := s.AccountID
	s.mu.Unlock()
	return httpprovider.Config{
		ProviderName:         "simpay",
		BaseURL:              s.URL,
		AccountID:            accountID,
		APIKeyFile:           keyFile,
		CAFile:               s.CAFile,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           2,
		LookupLagGraceMillis: 500,
	}
}

func (s *Server) OperatorConfig() httpprovider.Config {
	s.mu.Lock()
	keyFile := s.OperatorAPIKeyFile
	accountID := s.AccountID
	s.mu.Unlock()
	return httpprovider.Config{
		ProviderName:         "simpay",
		BaseURL:              s.URL,
		AccountID:            accountID,
		APIKeyFile:           keyFile,
		CAFile:               s.CAFile,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (s *Server) RotateAPIKey(t *testing.T) string {
	t.Helper()
	newKey := string(probe.Password())
	path := filepath.Join(t.TempDir(), "payment_api_key_rotated")
	if err := os.WriteFile(path, []byte(newKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.apiKey = newKey
	s.APIKeyFile = path
	s.mu.Unlock()
	return newKey
}

func (s *Server) QueueCharge(key string, actions ...ChargeAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chargeActions[key] = append(s.chargeActions[key], actions...)
}

func (s *Server) QueueInquiry(key string, actions ...InquiryAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inquiryActions[key] = append(s.inquiryActions[key], actions...)
}

func (s *Server) CountsForReservation(ctx context.Context, reservationRef string) (commands, inquiries, debits int, err error) {
	err = s.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.provider_audit_log WHERE kind = 'charge_command' AND reservation_ref = $1),
		(SELECT count(*) FROM app.provider_audit_log l
			WHERE l.kind = 'status_inquiry'
				AND (l.reservation_ref = $1
					OR EXISTS (SELECT 1 FROM app.provider_charges c WHERE c.merchant_ref = l.merchant_ref AND c.reservation_ref = $1))),
		(SELECT count(*) FROM app.provider_charges WHERE reservation_ref = $1 AND status = 'succeeded')`,
		reservationRef).Scan(&commands, &inquiries, &debits)
	return commands, inquiries, debits, err
}

func (s *Server) InquiriesForReference(ctx context.Context, merchantRef string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM app.provider_audit_log WHERE kind = 'status_inquiry' AND merchant_ref = $1`, merchantRef).Scan(&n)
	return n, err
}

func (s *Server) ChargesForReference(ctx context.Context, merchantRef string) ([]StoredCharge, error) {
	rows, err := s.pool.Query(ctx, `SELECT charge_id, merchant_ref, reservation_ref, amount_minor, currency, status,
		COALESCE(decline_code, ''), settled_at
		FROM app.provider_charges
		WHERE merchant_ref = $1
		ORDER BY created_at ASC, charge_id ASC`, merchantRef)
	if err != nil {
		return nil, err
	}
	return pgx.AppendRows([]StoredCharge(nil), rows, pgx.RowToStructByPos[StoredCharge])
}

func (s *Server) SettleCharge(ctx context.Context, chargeID, status, declineCode string) error {
	var dec *string
	if declineCode != "" {
		dec = &declineCode
	}
	tag, err := s.pool.Exec(ctx, `UPDATE app.provider_charges
		SET status = $2, decline_code = $3, settled_at = clock_timestamp()
		WHERE charge_id = $1`, chargeID, status, dec)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	return nil
}

func (s *Server) MakeVisible(ctx context.Context, chargeID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE app.provider_charges
		SET visible_at = clock_timestamp() - interval '1 second'
		WHERE charge_id = $1`, chargeID)
	return err
}

func (s *Server) ExpireIdempotencyKey(ctx context.Context, key string) error {
	_, err := s.pool.Exec(ctx, `UPDATE app.provider_idempotency_keys
		SET expires_at = clock_timestamp() - interval '1 second'
		WHERE idempotency_key = $1`, key)
	return err
}

func (s *Server) popChargeAction(key string) (ChargeAction, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.chargeActions[key]
	if len(list) == 0 {
		return ChargeAction{}, false
	}
	act := list[0]
	s.chargeActions[key] = list[1:]
	return act, true
}

func (s *Server) popInquiryAction(key string) (InquiryAction, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.inquiryActions[key]
	if len(list) == 0 {
		return InquiryAction{}, false
	}
	act := list[0]
	s.inquiryActions[key] = list[1:]
	return act, true
}

type wireCharge struct {
	ID             string `json:"id"`
	MerchantRef    string `json:"merchant_ref"`
	ReservationRef string `json:"reservation_ref"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
	Status         string `json:"status"`
	DeclineCode    string `json:"decline_code,omitempty"`
	SettledAt      string `json:"settled_at,omitempty"`
}

func (s *Server) accountID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.AccountID
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/charges", s.handleInquiryByRef)
	mux.HandleFunc("GET /v1/charges/{id}", s.handleInquiryByID)
	mux.HandleFunc("POST /v1/charges", s.handleCharge)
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
			_, _ = w.Write([]byte(`{"code":"unauthorized"}`))
			return
		}
		if r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":"missing_user_agent"}`))
			return
		}
		if _, pattern := mux.Handler(r); pattern == "" || r.Method == http.MethodHead {
			if !isWorkerKey {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"restricted_api_key"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isWorkerKey && r.Method != http.MethodGet {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":"restricted_api_key"}`))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) handleInquiryByRef(w http.ResponseWriter, r *http.Request) {
	accountID := s.accountID()
	merchantRef := r.URL.Query().Get("merchant_ref")
	if merchantRef == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	act, hasAct := s.popInquiryAction(merchantRef)
	if hasAct && act.Status != 0 {
		s.recordAudit(r.Context(), "status_inquiry", accountID, merchantRef, "", "", act.Status)
		w.WriteHeader(act.Status)
		code := act.ErrorCode
		if code == "" {
			code = "provider_error"
		}
		_, _ = fmt.Fprintf(w, `{"code":%q}`, code)
		return
	}

	rows, err := s.pool.Query(r.Context(), `SELECT charge_id, merchant_ref, reservation_ref, amount_minor,
			currency, status, COALESCE(decline_code, ''), settled_at
		FROM app.provider_charges
		WHERE merchant_account = $1 AND merchant_ref = $2 AND visible_at <= clock_timestamp()
		ORDER BY created_at ASC, charge_id ASC`, accountID, merchantRef)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	resRef := ""
	charges, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (wireCharge, error) {
		var wc wireCharge
		var settledAt *time.Time
		if err := row.Scan(&wc.ID, &wc.MerchantRef, &wc.ReservationRef, &wc.AmountMinor, &wc.Currency, &wc.Status, &wc.DeclineCode, &settledAt); err != nil {
			return wireCharge{}, err
		}
		if resRef == "" {
			resRef = wc.ReservationRef
		}
		if settledAt != nil {
			wc.SettledAt = settledAt.UTC().Format(time.RFC3339Nano)
		}
		if hasAct && act.MismatchAmount {
			wc.AmountMinor++
		}
		return wc, nil
	})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	s.recordAudit(r.Context(), "status_inquiry", accountID, merchantRef, resRef, "", http.StatusOK)
	if act.HoldUntilDisconnect != nil {
		close(act.HoldUntilDisconnect)
		<-r.Context().Done()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if act.RawReply != "" {
		_, _ = io.WriteString(w, act.RawReply)
		return
	}
	_ = json.MarshalWrite(w, struct {
		Charges []wireCharge `json:"charges"`
	}{Charges: charges})
}

func (s *Server) handleInquiryByID(w http.ResponseWriter, r *http.Request) {
	accountID := s.accountID()
	chargeID := r.PathValue("id")
	act, hasAct := s.popInquiryAction(chargeID)
	if hasAct && act.Status != 0 {
		s.recordAudit(r.Context(), "status_inquiry", accountID, chargeID, "", "", act.Status)
		w.WriteHeader(act.Status)
		_, _ = fmt.Fprintf(w, `{"code":%q}`, act.ErrorCode)
		return
	}
	var (
		wc        wireCharge
		settledAt *time.Time
	)
	err := s.pool.QueryRow(r.Context(), `SELECT charge_id, merchant_ref, reservation_ref, amount_minor,
			currency, status, COALESCE(decline_code, ''), settled_at
		FROM app.provider_charges
		WHERE merchant_account = $1 AND charge_id = $2`, accountID, chargeID).Scan(
		&wc.ID, &wc.MerchantRef, &wc.ReservationRef, &wc.AmountMinor, &wc.Currency, &wc.Status, &wc.DeclineCode, &settledAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		s.recordAudit(r.Context(), "status_inquiry", accountID, chargeID, "", "", http.StatusNotFound)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":"not_found"}`))
		return
	}
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if settledAt != nil {
		wc.SettledAt = settledAt.UTC().Format(time.RFC3339Nano)
	}
	if hasAct && act.MismatchAmount {
		wc.AmountMinor++
	}
	s.recordAudit(r.Context(), "status_inquiry", accountID, wc.MerchantRef, wc.ReservationRef, "", http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	_ = json.MarshalWrite(w, wc)
}

func (s *Server) handleCharge(w http.ResponseWriter, r *http.Request) {
	accountID := s.accountID()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var req struct {
		MerchantRef    string `json:"merchant_ref"`
		ReservationRef string `json:"reservation_ref"`
		AmountMinor    int64  `json:"amount_minor"`
		Currency       string `json:"currency"`
		PaymentToken   string `json:"payment_token"`
	}
	if err := json.Unmarshal(raw, &req); err != nil || req.MerchantRef == "" || req.ReservationRef == "" || req.AmountMinor <= 0 || len(req.Currency) != 3 || req.PaymentToken == "" {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"code":"validation_error"}`))
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" || len(idemKey) > 256 {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"invalid_idempotency_key"}`))
		return
	}
	sum := sha256.Sum256(raw)
	flightKey := accountID + "|" + idemKey

	s.mu.Lock()
	if _, active := s.inFlight[flightKey]; active {
		s.mu.Unlock()
		s.recordAudit(r.Context(), "charge_command", accountID, req.MerchantRef, req.ReservationRef, idemKey, http.StatusConflict)
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"concurrent_idempotent_request"}`))
		return
	}
	s.inFlight[flightKey] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.inFlight, flightKey)
		s.mu.Unlock()
	}()

	act, hasAct := s.popChargeAction(idemKey)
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
		s.recordAudit(r.Context(), "charge_command", accountID, req.MerchantRef, req.ReservationRef, idemKey, act.Status)
		w.WriteHeader(act.Status)
		code := act.ErrorCode
		if code == "" {
			code = "provider_error"
		}
		_, _ = fmt.Fprintf(w, `{"code":%q}`, code)
		return
	}

	tx, err := s.pool.BeginTx(r.Context(), pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	var (
		savedHash     []byte
		savedChargeID string
		expiresAt     time.Time
		dbNow         time.Time
	)
	err = tx.QueryRow(r.Context(), `SELECT request_sha256, charge_id, expires_at, clock_timestamp()
		FROM app.provider_idempotency_keys
		WHERE merchant_account = $1 AND idempotency_key = $2
		FOR UPDATE`, accountID, idemKey).Scan(&savedHash, &savedChargeID, &expiresAt, &dbNow)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	if err == nil && dbNow.Before(expiresAt) {
		if !bytes.Equal(savedHash, sum[:]) {
			_ = tx.Rollback(r.Context())
			s.recordAudit(r.Context(), "charge_command", accountID, req.MerchantRef, req.ReservationRef, idemKey, http.StatusConflict)
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"idempotency_payload_mismatch"}`))
			return
		}
		var (
			wc        wireCharge
			settledAt *time.Time
		)
		if err := tx.QueryRow(r.Context(), `SELECT charge_id, merchant_ref, reservation_ref, amount_minor,
				currency, status, COALESCE(decline_code, ''), settled_at
			FROM app.provider_charges WHERE charge_id = $1`, savedChargeID).Scan(
			&wc.ID, &wc.MerchantRef, &wc.ReservationRef, &wc.AmountMinor, &wc.Currency, &wc.Status, &wc.DeclineCode, &settledAt,
		); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if settledAt != nil {
			wc.SettledAt = settledAt.UTC().Format(time.RFC3339Nano)
		}
		if _, err := tx.Exec(r.Context(), `INSERT INTO app.provider_audit_log
			(kind, merchant_account, merchant_ref, reservation_ref, idempotency_key, http_status)
			VALUES ('charge_command', $1, $2, $3, $4, 200)`,
			accountID, req.MerchantRef, req.ReservationRef, idemKey); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if err := tx.Commit(r.Context()); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if hasAct && act.Committed != nil {
			close(act.Committed)
		}
		if hasAct && act.DropAfterCommit {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Idempotent-Replayed", "true")
		_ = json.MarshalWrite(w, wc)
		return
	}

	status := "succeeded"
	var declineCode *string
	switch {
	case hasAct && act.Processing:
		status = "processing"
	case hasAct && act.DeclineCode != "":
		status = "declined"
		d := act.DeclineCode
		declineCode = &d
	case req.PaymentToken == "tok_synth_decline":
		status = "declined"
		d := "insufficient_funds"
		declineCode = &d
	case req.PaymentToken == "tok_synth_async":
		status = "processing"
	}

	var seq int64
	if err := tx.QueryRow(r.Context(), `SELECT nextval('app.provider_charge_seq')`).Scan(&seq); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	chargeID := fmt.Sprintf("chg_%06d", seq)
	if act.ChargeID != "" {
		chargeID = act.ChargeID
	}
	visibleDelaySec := act.VisibleDelay.Seconds()
	var settledAt *time.Time
	err = tx.QueryRow(r.Context(), `INSERT INTO app.provider_charges
		(charge_id, merchant_account, merchant_ref, reservation_ref, amount_minor, currency,
		 request_sha256, status, decline_code, visible_at, settled_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
			clock_timestamp() + ($10::double precision * interval '1 second'),
			CASE WHEN $8 IN ('succeeded', 'declined') THEN clock_timestamp() ELSE NULL END)
		RETURNING settled_at`,
		chargeID, accountID, req.MerchantRef, req.ReservationRef, req.AmountMinor, req.Currency,
		sum[:], status, declineCode, visibleDelaySec).Scan(&settledAt)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	s.mu.Lock()
	ttlSec := s.idempotencyTTL.Seconds()
	s.mu.Unlock()
	if _, err := tx.Exec(r.Context(), `INSERT INTO app.provider_idempotency_keys
		(merchant_account, idempotency_key, request_sha256, charge_id, expires_at)
		VALUES ($1, $2, $3, $4, clock_timestamp() + ($5::double precision * interval '1 second'))
		ON CONFLICT (merchant_account, idempotency_key) DO UPDATE
		SET request_sha256 = EXCLUDED.request_sha256,
			charge_id = EXCLUDED.charge_id,
			expires_at = EXCLUDED.expires_at`,
		accountID, idemKey, sum[:], chargeID, ttlSec); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if _, err := tx.Exec(r.Context(), `INSERT INTO app.provider_audit_log
		(kind, merchant_account, merchant_ref, reservation_ref, idempotency_key, http_status)
		VALUES ('charge_command', $1, $2, $3, $4, 200)`,
		accountID, req.MerchantRef, req.ReservationRef, idemKey); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	if hasAct && act.Committed != nil {
		close(act.Committed)
	}
	if act.HoldCommittedAttempt != nil {
		select {
		case act.HoldCommittedAttempt <- r.Header.Get("X-Attempt-Id"):
			<-r.Context().Done()
		case <-r.Context().Done():
		}
		return
	}
	if hasAct && act.DelayAfterCommit > 0 {
		timer := time.NewTimer(act.DelayAfterCommit)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	if hasAct && act.DropAfterCommit {
		panic(http.ErrAbortHandler)
	}
	if act.RawReply != "" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, act.RawReply)
		return
	}

	wc := wireCharge{
		ID:             chargeID,
		MerchantRef:    req.MerchantRef,
		ReservationRef: req.ReservationRef,
		AmountMinor:    req.AmountMinor,
		Currency:       req.Currency,
		Status:         status,
	}
	if declineCode != nil {
		wc.DeclineCode = *declineCode
	}
	if settledAt != nil {
		wc.SettledAt = settledAt.UTC().Format(time.RFC3339Nano)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.MarshalWrite(w, wc)
}

func (s *Server) recordAudit(ctx context.Context, kind, accountID, merchantRef, reservationRef, idemKey string, status int) {
	_, _ = s.pool.Exec(ctx, `INSERT INTO app.provider_audit_log
		(kind, merchant_account, merchant_ref, reservation_ref, idempotency_key, http_status)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		kind, accountID, merchantRef, reservationRef, idemKey, status)
}
