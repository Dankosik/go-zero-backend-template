package paymenttest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/tests/fixtures/internal/providerstub"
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

	creds *providerstub.Credentials
	pool  *pgxpool.Pool
	srv   *httptest.Server

	mu             sync.Mutex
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
		creds:          providerstub.NewCredentials(key, opKey),
		pool:           pool,
		idempotencyTTL: 24 * time.Hour,
		inFlight:       make(map[string]struct{}),
		chargeActions:  make(map[string][]ChargeAction),
		inquiryActions: make(map[string][]InquiryAction),
	}
	s.srv, s.CAFile, s.APIKeyFile, s.OperatorAPIKeyFile = providerstub.StartTLS(t, "payment", s.routes(), s.creds)
	s.URL = s.srv.URL
	return s
}

func (s *Server) CurrentAPIKey() string {
	return s.creds.CurrentAPIKey()
}

func (s *Server) CurrentAPIKeyFile() string {
	return s.creds.CurrentAPIKeyFile()
}

func (s *Server) Config() httpprovider.Config {
	return httpprovider.Config{
		ProviderName:         "simpay",
		BaseURL:              s.URL,
		AccountID:            s.AccountID,
		APIKeyFile:           s.creds.CurrentAPIKeyFile(),
		CAFile:               s.CAFile,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           2,
		LookupLagGraceMillis: 500,
	}
}

func (s *Server) OperatorConfig() httpprovider.Config {
	return httpprovider.Config{
		ProviderName:         "simpay",
		BaseURL:              s.URL,
		AccountID:            s.AccountID,
		APIKeyFile:           s.OperatorAPIKeyFile,
		CAFile:               s.CAFile,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (s *Server) RotateAPIKey(t *testing.T) string {
	t.Helper()
	return s.creds.RotateAPIKey(t)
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
		dec = new(declineCode)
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
	return providerstub.PopAction(s.chargeActions, key)
}

func (s *Server) popInquiryAction(key string) (InquiryAction, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return providerstub.PopAction(s.inquiryActions, key)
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

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/charges", s.handleInquiryByRef)
	mux.HandleFunc("GET /v1/charges/{id}", s.handleInquiryByID)
	mux.HandleFunc("POST /v1/charges", s.handleCharge)
	return s.creds.AuthMiddleware(mux, providerstub.AuthResponses{
		Unauthorized:     `{"code":"unauthorized"}`,
		MissingUserAgent: `{"code":"missing_user_agent"}`,
		RestrictedAPIKey: `{"code":"restricted_api_key"}`,
	})
}

func (s *Server) handleInquiryByRef(w http.ResponseWriter, r *http.Request) {
	accountID := s.AccountID
	merchantRef := r.URL.Query().Get("merchant_ref")
	if merchantRef == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	act, hasAct := s.popInquiryAction(merchantRef)
	if hasAct && act.Status != 0 {
		s.recordAudit(r.Context(), "status_inquiry", accountID, merchantRef, "", "", act.Status)
		w.WriteHeader(act.Status)
		_, _ = fmt.Fprintf(w, `{"code":%q}`, cmp.Or(act.ErrorCode, "provider_error"))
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
	if hasAct && act.HoldUntilDisconnect != nil {
		close(act.HoldUntilDisconnect)
		<-r.Context().Done()
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Type", "application/json")
	if hasAct && act.RawReply != "" {
		_, _ = io.WriteString(w, act.RawReply)
		return
	}
	_ = json.MarshalWrite(w, struct {
		Charges []wireCharge `json:"charges"`
	}{Charges: charges})
}

func (s *Server) handleInquiryByID(w http.ResponseWriter, r *http.Request) {
	accountID := s.AccountID
	chargeID := r.PathValue("id")
	act, hasAct := s.popInquiryAction(chargeID)
	if hasAct && act.Status != 0 {
		s.recordAudit(r.Context(), "status_inquiry", accountID, chargeID, "", "", act.Status)
		w.WriteHeader(act.Status)
		_, _ = fmt.Fprintf(w, `{"code":%q}`, cmp.Or(act.ErrorCode, "provider_error"))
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
		if hasAct && act.HoldUntilDisconnect != nil {
			s.recordAudit(r.Context(), "status_inquiry", accountID, chargeID, "", "", http.StatusNotFound)
			close(act.HoldUntilDisconnect)
			<-r.Context().Done()
			panic(http.ErrAbortHandler)
		}
		if hasAct && act.RawReply != "" {
			s.recordAudit(r.Context(), "status_inquiry", accountID, chargeID, "", "", http.StatusOK)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, act.RawReply)
			return
		}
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
	if hasAct && act.HoldUntilDisconnect != nil {
		close(act.HoldUntilDisconnect)
		<-r.Context().Done()
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Type", "application/json")
	if hasAct && act.RawReply != "" {
		_, _ = io.WriteString(w, act.RawReply)
		return
	}
	_ = json.MarshalWrite(w, wc)
}

func (s *Server) handleCharge(w http.ResponseWriter, r *http.Request) {
	accountID := s.AccountID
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
			panic(http.ErrAbortHandler)
		}
	}
	if hasAct && act.Status != 0 {
		s.recordAudit(r.Context(), "charge_command", accountID, req.MerchantRef, req.ReservationRef, idemKey, act.Status)
		w.WriteHeader(act.Status)
		_, _ = fmt.Fprintf(w, `{"code":%q}`, cmp.Or(act.ErrorCode, "provider_error"))
		return
	}

	tx, err := s.pool.BeginTx(r.Context(), pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	defer rollbackTx(r.Context(), tx)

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
			rollbackTx(r.Context(), tx)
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
		finishChargeReply(w, r, wc, true, act, hasAct)
		return
	}

	status := "succeeded"
	var declineCode *string
	switch {
	case hasAct && act.Processing:
		status = "processing"
	case hasAct && act.DeclineCode != "":
		status = "declined"
		declineCode = new(act.DeclineCode)
	case req.PaymentToken == "tok_synth_decline":
		status = "declined"
		declineCode = new("insufficient_funds")
	case req.PaymentToken == "tok_synth_async":
		status = "processing"
	}

	var seq int64
	if err := tx.QueryRow(r.Context(), `SELECT nextval('app.provider_charge_seq')`).Scan(&seq); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	chargeID := cmp.Or(act.ChargeID, fmt.Sprintf("chg_%06d", seq))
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
	finishChargeReply(w, r, wc, false, act, hasAct)
}

func finishChargeReply(w http.ResponseWriter, r *http.Request, wc wireCharge, replayed bool, act ChargeAction, hasAct bool) {
	if hasAct && act.Committed != nil {
		close(act.Committed)
	}
	if hasAct && act.HoldCommittedAttempt != nil {
		select {
		case act.HoldCommittedAttempt <- r.Header.Get("X-Attempt-Id"):
			<-r.Context().Done()
		case <-r.Context().Done():
		}
		panic(http.ErrAbortHandler)
	}
	if hasAct && act.DelayAfterCommit > 0 {
		timer := time.NewTimer(act.DelayAfterCommit)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			panic(http.ErrAbortHandler)
		}
	}
	if hasAct && act.DropAfterCommit {
		providerstub.AbortConn(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	if hasAct && act.RawReply != "" {
		_, _ = io.WriteString(w, act.RawReply)
		return
	}
	_ = json.MarshalWrite(w, wc)
}

func rollbackTx(ctx context.Context, tx pgx.Tx) {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(rbCtx)
}

func (s *Server) recordAudit(ctx context.Context, kind, accountID, merchantRef, reservationRef, idemKey string, status int) {
	_, _ = s.pool.Exec(ctx, `INSERT INTO app.provider_audit_log
		(kind, merchant_account, merchant_ref, reservation_ref, idempotency_key, http_status)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		kind, accountID, merchantRef, reservationRef, idemKey, status)
}
