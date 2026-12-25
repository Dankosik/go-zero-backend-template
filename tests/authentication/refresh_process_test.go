//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

type stopBeforeSave struct{}

func (stopBeforeSave) TraceQueryStart(ctx context.Context, _ *pgx.Conn, query pgx.TraceQueryStartData) context.Context {
	if strings.Contains(query.SQL, "version=version+1") {
		os.Exit(23)
	}
	return ctx
}

func (stopBeforeSave) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type refreshProcess struct {
	Issuer      string    `json:"issuer"`
	Schema      string    `json:"schema"`
	Cookie      string    `json:"cookie"`
	Certificate []byte    `json:"certificate"`
	Key         []byte    `json:"key"`
	Now         time.Time `json:"now"`
}

func TestRefreshProcessLoss(t *testing.T) {
	if os.Getenv("P15_STOP_BEFORE_SAVE") == "1" {
		var input refreshProcess
		if err := json.UnmarshalRead(os.Stdin, &input); err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(input.Certificate)
		if err != nil {
			t.Fatal(err)
		}
		provider := &identitytest.Provider{Issuer: input.Issuer, Roots: x509.NewCertPool()}
		provider.Roots.AddCert(cert)
		f := sessionTest{provider: provider, cfg: sessionConfig(input.Key, func() time.Time { return input.Now })}
		f.cfg.RefreshTimeout = 5 * time.Second
		cfg, err := pgxpool.ParseConfig(os.Getenv("P15_DATABASE_URL"))
		if err != nil {
			t.Fatal("invalid database URL")
		}
		cfg.ConnConfig.RuntimeParams["search_path"] = input.Schema
		cfg.ConnConfig.Tracer = stopBeforeSave{}
		s := f.withPool(t, cfg)
		w := send(s, get(session, &http.Cookie{Name: "__Host-session", Value: input.Cookie}))
		t.Fatalf("refresh never attempted to save a replacement: %d", w.Code)
	}
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
	f := newSessionTest(t)
	a := f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.Advance(6 * time.Minute)
	pair := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) { _ = json.MarshalWrite(w, pair) })
	resp, err := a.trust.Client().Get(f.provider.Issuer + "/protocol/openid-connect/certs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	input, err := json.Marshal(refreshProcess{
		Issuer: f.provider.Issuer, Certificate: resp.TLS.PeerCertificates[0].Raw, Now: f.provider.Now(),
		Schema: f.pool.Config().ConnConfig.RuntimeParams["search_path"], Cookie: cookie.Value, Key: f.cfg.Keys["v1"],
	})
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestRefreshProcessLoss$")
	cmd.Env = append(os.Environ(), "P15_STOP_BEFORE_SAVE=1")
	cmd.Stdin = bytes.NewReader(input)
	if exit, ok := errors.AsType[*exec.ExitError](cmd.Run()); !ok || exit.ExitCode() != 23 {
		t.Fatal("child did not exit immediately before saving rotated credentials")
	}
	b := f.replica(t)
	f.check(t, b, cookie, false, 503)
	if _, err := f.pool.Exec(t.Context(),
		"UPDATE identity_sessions SET refreshing_until=clock_timestamp()-interval '1 second' WHERE cookie_hash=$1", cookieHash(cookie)); err != nil {
		t.Fatal(err)
	}
	f.check(t, b, cookie, false, 401)
	if f.provider.Refreshes() != 1 {
		t.Fatal("old token was submitted again after process loss")
	}
}
