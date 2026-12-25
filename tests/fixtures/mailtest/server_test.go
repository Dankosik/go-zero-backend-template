package mailtest_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/tests/fixtures/mailtest"
)

func newTestClient(t *testing.T, caFile string) *http.Client {
	t.Helper()
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("failed to parse CA cert")
	}
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13},
			DisableKeepAlives: true,
		},
		Timeout: 5 * time.Second,
	}
}

func sendRequest(ctx context.Context, client *http.Client, baseURL, method, path, key, idemKey, body string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != "" {
		req.GetBody = nil
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	req.Header.Set("User-Agent", "mailtest-unit/1.0")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	return client.Do(req)
}

func TestServerAcceptHoldRawReplyAndAbortGET(t *testing.T) {
	t.Parallel()
	srv := mailtest.Start(t)
	srv.SetNextID(func(seq int) string { return fmt.Sprintf("custom-%d", seq) })
	client := newTestClient(t, srv.CAFile)
	send := func(method, path, key, idemKey, body string) (*http.Response, error) {
		return sendRequest(t.Context(), client, srv.URL, method, path, key, idemKey, body)
	}

	const payload = `{"from":"a@example.test","to":["b@example.test"],"subject":"hi","text":"t","html":"<p>t</p>"}`

	resp, err := send(http.MethodPost, "/emails", srv.OperatorAPIKey, "k0", payload)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("operator POST status = %d, want 403", resp.StatusCode)
	}

	resp, err = send(http.MethodPut, "/emails", srv.APIKey, "k0", payload)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unexpected method PUT /emails status = %d, want 404", resp.StatusCode)
	}

	accepted, release := srv.HoldNextAccept("k-hold")
	postDone := make(chan error, 1)
	var wg sync.WaitGroup
	defer func() {
		release()
		wg.Wait()
	}()
	ctx := t.Context()
	apiKey := srv.CurrentAPIKey()
	wg.Go(func() {
		r, err := sendRequest(ctx, client, srv.URL, http.MethodPost, "/emails", apiKey, "k-hold", payload)
		if err == nil {
			_ = r.Body.Close()
		}
		postDone <- err
	})
	select {
	case <-accepted:
	case err := <-postDone:
		t.Fatalf("POST finished before Accepted signaled: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Accepted")
	}

	stored, ok := srv.ByKey("k-hold")
	if !ok || stored.ID != "custom-1" || !bytes.Equal(stored.RawBody, []byte(payload)) {
		t.Fatalf("stored email mismatch: ok=%v stored=%+v", ok, stored)
	}
	stored.RawBody[0] = 'X'
	again, _ := srv.ByKey("k-hold")
	if again.RawBody[0] != '{' {
		t.Fatal("mutating ByKey().RawBody mutated stored email")
	}

	release()
	if err := <-postDone; err == nil {
		t.Fatal("expected dropped POST after HoldNextAccept to fail with network error")
	}
	if srv.CallsFor("k-hold") != 1 || len(srv.Accepted()) != 1 {
		t.Fatalf("counts calls=%d accepted=%d, want 1 and 1", srv.CallsFor("k-hold"), len(srv.Accepted()))
	}

	srv.QueueFor("k-hold", mailtest.Action{DropAfterAccept: true})
	if replayDrop, err := send(http.MethodPost, "/emails", srv.CurrentAPIKey(), "k-hold", payload); err == nil {
		_ = replayDrop.Body.Close()
		t.Fatal("expected replay DropAfterAccept to abort connection")
	}

	srv.QueueFor("k-hold", mailtest.Action{InvalidJSON200: true})
	replayInvalid, err := send(http.MethodPost, "/emails", srv.CurrentAPIKey(), "k-hold", payload)
	if err != nil {
		t.Fatal(err)
	}
	replayInvalidBody, err := io.ReadAll(replayInvalid.Body)
	_ = replayInvalid.Body.Close()
	if err != nil || replayInvalid.StatusCode != http.StatusOK || replayInvalid.Header.Get("Idempotent-Replayed") != "true" || string(replayInvalidBody) != `{"id":""}` {
		t.Fatalf("replay InvalidJSON200 got status=%d header=%q body=%q err=%v", replayInvalid.StatusCode, replayInvalid.Header.Get("Idempotent-Replayed"), replayInvalidBody, err)
	}

	srv.QueueFor("k-raw", mailtest.Action{RawReply: []byte(`{"id":"a/b"}`)})
	rawResp, err := send(http.MethodPost, "/emails", srv.APIKey, "k-raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	rawBody, err := io.ReadAll(rawResp.Body)
	_ = rawResp.Body.Close()
	if err != nil || rawResp.StatusCode != http.StatusOK || string(rawBody) != `{"id":"a/b"}` {
		t.Fatalf("RawReply got status=%d body=%q err=%v", rawResp.StatusCode, rawBody, err)
	}

	srv.SetAbortGET(true)
	if getResp, err := send(http.MethodGet, "/emails/custom-1", srv.OperatorAPIKey, "", ""); err == nil {
		_ = getResp.Body.Close()
		t.Fatal("expected aborted GET to fail")
	}
	if srv.RetrieveCalls() != 1 {
		t.Fatalf("RetrieveCalls = %d, want 1", srv.RetrieveCalls())
	}

	srv.SetAbortGET(false)
	dupJSON := `{"id":"custom-1","tags":[{"name":"delivery_id","value":"a","value":"b"}]}`
	srv.SetRawGETReply([]byte(dupJSON))
	getResp, err := send(http.MethodGet, "/emails/custom-1", srv.OperatorAPIKey, "", "")
	if err != nil {
		t.Fatal(err)
	}
	getBody, err := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if err != nil || getResp.StatusCode != http.StatusOK || string(getBody) != dupJSON {
		t.Fatalf("SetRawGETReply got status=%d body=%q err=%v", getResp.StatusCode, getBody, err)
	}

	srv.SetRawGETReply(nil)
	okResp, err := send(http.MethodGet, "/emails/custom-1", srv.OperatorAPIKey, "", "")
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		ID        string `json:"id"`
		LastEvent string `json:"last_event"`
	}
	err = json.UnmarshalRead(okResp.Body, &status)
	_ = okResp.Body.Close()
	if err != nil || okResp.StatusCode != http.StatusOK || status.ID != "custom-1" || status.LastEvent != "delivered" {
		t.Fatalf("GET after clearing raw reply: status=%d body=%+v err=%v", okResp.StatusCode, status, err)
	}
}

func TestServerRotateAPIKeySurvivesSubtestAndConcurrentAccess(t *testing.T) {
	srv := mailtest.Start(t)
	initialKey := srv.APIKey
	initialFile := srv.APIKeyFile
	if srv.CurrentAPIKey() != initialKey || srv.CurrentAPIKeyFile() != initialFile {
		t.Fatalf("initial key mismatch: got (%q, %q), want (%q, %q)", srv.CurrentAPIKey(), srv.CurrentAPIKeyFile(), initialKey, initialFile)
	}

	var rotatedKey, rotatedFile string
	t.Run("rotate_in_subtest", func(t *testing.T) {
		rotatedKey = srv.RotateAPIKey(t)
		rotatedFile = srv.CurrentAPIKeyFile()
	})

	if srv.APIKey != initialKey || srv.APIKeyFile != initialFile {
		t.Fatalf("initial exported fields mutated: got (%q, %q), want (%q, %q)", srv.APIKey, srv.APIKeyFile, initialKey, initialFile)
	}
	if rotatedKey == initialKey || rotatedFile == initialFile {
		t.Fatalf("rotation did not produce a distinct key/file: key=%q file=%q", rotatedKey, rotatedFile)
	}
	if srv.CurrentAPIKey() != rotatedKey || srv.Config("Sender <no-reply@example.test>").APIKeyFile != rotatedFile {
		t.Fatalf("rotated getters/Config mismatch: key=%q cfgFile=%q", srv.CurrentAPIKey(), srv.Config("Sender <no-reply@example.test>").APIKeyFile)
	}
	raw, err := os.ReadFile(rotatedFile)
	if err != nil || strings.TrimSpace(string(raw)) != rotatedKey {
		t.Fatalf("rotated key file did not survive subtest cleanup: err=%v content=%q", err, raw)
	}

	client := newTestClient(t, srv.CAFile)
	const payload = `{"from":"a@example.test","to":["b@example.test"],"subject":"hi","text":"t","html":"<p>t</p>"}`
	oldResp, err := sendRequest(t.Context(), client, srv.URL, http.MethodPost, "/emails", initialKey, "k-old", payload)
	if err != nil {
		t.Fatal(err)
	}
	_ = oldResp.Body.Close()
	if oldResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old key status = %d, want 401", oldResp.StatusCode)
	}

	rotatedClient, err := resend.New(srv.Config("Sender <no-reply@example.test>"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rotatedClient.CloseIdleConnections)
	outbound, err := rotatedClient.Prepare(mailworker.ProviderRequest{
		IdempotencyKey: "k-rot-ok",
		ReferenceID:    "k-rot-ok",
		TemplateTag:    "invite_v1",
		To:             "user@example.test",
		Subject:        "Welcome",
		Text:           "hello",
		HTML:           "<p>hello</p>",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbound.Send(t.Context()); err != nil {
		t.Fatalf("send with rotated key failed: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	ctx := t.Context()
	for range 4 {
		wg.Go(func() {
			for range 5 {
				cfg := srv.Config("Sender <no-reply@example.test>")
				key := srv.CurrentAPIKey()
				file := srv.CurrentAPIKeyFile()
				if cfg.APIKeyFile == "" || key == "" || file == "" {
					errCh <- errors.New("empty key or file during concurrent rotation")
					return
				}
				resp, err := sendRequest(ctx, client, srv.URL, http.MethodGet, "/emails/missing", srv.OperatorAPIKey, "", "")
				if err != nil {
					errCh <- err
					return
				}
				_ = resp.Body.Close()
			}
		})
	}
	for range 5 {
		_ = srv.RotateAPIKey(t)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestServerWithResendClientAndStandaloneHandler(t *testing.T) {
	t.Parallel()
	srv := mailtest.Start(t)
	workerClient, err := resend.New(srv.Config("Sender <no-reply@example.test>"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(workerClient.CloseIdleConnections)
	opClient, err := resend.New(srv.OperatorConfig("Sender <no-reply@example.test>"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(opClient.CloseIdleConnections)

	outbound, err := workerClient.Prepare(mailworker.ProviderRequest{
		IdempotencyKey: "del-1",
		ReferenceID:    "del-1",
		TemplateTag:    "invite_v1",
		To:             "user@example.test",
		Subject:        "Welcome",
		Text:           "hello",
		HTML:           "<p>hello</p>",
	})
	if err != nil {
		t.Fatal(err)
	}

	srv.QueueFor("del-1", mailtest.Action{RawReply: []byte(`{"id":"a/b"}`)})
	if _, err := outbound.Send(t.Context()); err == nil {
		t.Fatal("expected unusable RawReply ID to fail")
	}
	rec, ok := srv.ByKey("del-1")
	if !ok || len(rec.RawBody) == 0 {
		t.Fatalf("expected stored email with RawBody: ok=%v", ok)
	}

	srv.SetAbortGET(true)
	if _, err := opClient.VerifyDelivery(t.Context(), "del-1", rec.ID); !errors.Is(err, mailworker.ErrUnavailable) {
		t.Fatalf("aborted GET VerifyDelivery = %v, want ErrUnavailable", err)
	}

	srv.SetAbortGET(false)
	dup := fmt.Sprintf(`{"id":%q,"tags":[{"name":"delivery_id","value":"other","value":%q}]}`, rec.ID, "del-1")
	srv.SetRawGETReply([]byte(dup))
	if _, err := opClient.VerifyDelivery(t.Context(), "del-1", rec.ID); !errors.Is(err, mailworker.ErrInvalidReply) {
		t.Fatalf("duplicate-key GET VerifyDelivery = %v, want ErrInvalidReply", err)
	}

	srv.SetRawGETReply(nil)
	status, err := opClient.VerifyDelivery(t.Context(), "del-1", rec.ID)
	if err != nil || status.ID != rec.ID {
		t.Fatalf("restored VerifyDelivery = %+v, %v", status, err)
	}

	srv.Close()
	if _, err := outbound.Send(t.Context()); err == nil {
		t.Fatal("expected Send after Close to fail")
	}

	handler := mailtest.New("only-worker-key", "")
	emptyAuthReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/emails/1", http.NoBody)
	emptyAuthReq.Header.Set("Authorization", "Bearer ")
	emptyAuthReq.Header.Set("User-Agent", "probe/1.0")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, emptyAuthReq)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("empty operator key accepted Bearer empty token: status=%d, want 401", w.Code)
	}
}
