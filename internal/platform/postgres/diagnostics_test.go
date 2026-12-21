package postgres_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/core/logx"
)

func TestClassify(t *testing.T) {
	cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, os.ErrDeadlineExceeded
	}
	_, timeout := pgconn.ConnectConfig(t.Context(), cfg)
	if !pgconn.Timeout(timeout) || errors.Is(timeout, context.DeadlineExceeded) {
		t.Fatal("expected a driver timeout independent of the caller deadline")
	}
	for _, tt := range []struct {
		err   error
		kind  postgres.Kind
		cause string
	}{
		{nil, postgres.Other, "none"},
		{timeout, postgres.Timeout, "deadline"},
		{context.DeadlineExceeded, postgres.Timeout, "deadline"},
		{context.Canceled, postgres.Canceled, "canceled"},
		{pgconn.ErrConnClosed, postgres.Unavailable, "connection"},
		{&tls.CertificateVerificationError{Err: errors.New("untrusted")}, postgres.Unavailable, "trust"},
		{postgres.ErrTarget, postgres.Target, "target"},
		{&pgconn.PgError{Code: "23505"}, postgres.UniqueViolation, "23505"},
		{&pgconn.PgError{Code: "57014"}, postgres.Timeout, "57014"},
		{&pgconn.PgError{Code: "secret"}, postgres.Other, "failed"},
	} {
		if kind, cause := postgres.Classify(t.Context(), tt.err); kind != tt.kind || cause != tt.cause {
			t.Errorf("%T classified as %v/%s, want %v/%s", tt.err, kind, cause, tt.kind, tt.cause)
		}
	}
	for _, code := range []string{"40001", "40P01", "55P03", "53300", "42501", "42P01", "42703", "57P01", "57P02", "57P03", "28P01", "28000", "3D000"} {
		err := errors.Join(errors.New("command"), &pgconn.PgError{Code: code})
		if kind, cause := postgres.Classify(t.Context(), err); kind != postgres.Unavailable || cause != code {
			t.Errorf("%s classified as %v/%s", code, kind, cause)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if kind, cause := postgres.Classify(ctx, pgconn.ErrConnClosed); kind != postgres.Canceled || cause != "canceled" {
		t.Fatal("connection error masked caller cancellation")
	}
}

func TestObservePool(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))
	_, cause := postgres.Classify(ctx, &pgconn.PgError{
		Code: "42501", Message: "secret@example.test", Detail: "SELECT secret",
	})
	postgres.Observe(ctx, pool, "ledger postgres", "write", time.Millisecond, "unavailable", cause)
	var event map[string]any
	if json.Unmarshal(logs.Bytes(), &event) != nil || bytes.Contains(logs.Bytes(), []byte("secret")) || bytes.Contains(logs.Bytes(), []byte("pgxTestCanary")) {
		t.Fatal("diagnostic malformed or leaked sensitive data")
	}
	if event["phase"] != "write" || event["outcome"] != "unavailable" || event["cause"] != "42501" || event["max"] != float64(1) {
		t.Fatal("incorrect phase, result or pool capacity")
	}
	for _, key := range []string{"acquired", "idle", "constructing", "canceled_acquires", "empty_wait_ms"} {
		if event[key] != float64(0) {
			t.Errorf("missing or nonzero %s on a fresh pool", key)
		}
	}
}
