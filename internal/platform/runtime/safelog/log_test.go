package safelog_test

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/runtime/safelog"
)

func TestWriterFiltersUnknownFieldsAndRawErrors(t *testing.T) {
	const (
		marker   = "private-marker@example.test"
		nested   = "nested-secret-marker"
		provider = "provider-body-marker"
	)
	var buf bytes.Buffer
	writer := safelog.NewWriter(logx.NewWriter(&buf))

	writer.Info("http request",
		logx.Field("method", "POST"),
		logx.Field("route", "/v1/invitations/:id"),
		logx.Field("status", 201),
		logx.Field("op_ref", "0123456789abcdef"),
		logx.Field("op_outcome", "created"),
		logx.Field("email", marker),
		logx.Field("token", "Bearer eyJsecret"),
		logx.Field("provider_body", provider),
		logx.Field("reason", marker),
		logx.Field("cause", "http:"+provider),
	)
	writer.Error("listen tcp 127.0.0.1:8443: bind: address already in use")
	writer.Error(fmt.Errorf("wrap: %w", errors.New(nested)).Error())
	writer.Error(errors.New(nested))
	writer.Debug("debug: " + marker)
	writer.Slow("slow: "+marker, logx.Field("secret", marker), logx.Field("phase", "acquire"))
	writer.Stat("stat: "+marker, logx.Field("secret", marker), logx.Field("acquired", 1))
	writer.Info("Got signal terminated, shutting down...")
	writer.Info("Got signal " + marker + ", shutting down...")
	writer.Info("Still alive after 4s, going to force kill the process...")
	writer.Info("Still alive after 0s, going to force kill the process...")
	writer.Info("Still alive after -4s, going to force kill the process...")
	writer.Info("Still alive after 4.0s, going to force kill the process...")
	writer.Info("Still alive after 127.0.0.1, going to force kill the process...")
	writer.Stack("panic: " + marker)
	writer.Severe("fatal: " + marker)
	writer.Alert("alert: " + marker)

	out := buf.String()
	for _, forbidden := range []string{
		marker, nested, provider, "eyJsecret", "127.0.0.1", "8443",
		"address already in use", `"email"`, `"token"`, `"provider_body"`, `"secret"`,
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("safe log writer leaked %q: %s", forbidden, out)
		}
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 17 {
		t.Fatalf("got %d log lines, want 17: %s", len(lines), out)
	}
	if !strings.Contains(out, "Got signal terminated, shutting down...") || !strings.Contains(out, "Still alive after 4s, going to force kill the process...") {
		t.Fatalf("safe log writer dropped shutdown lifecycle logs: %s", out)
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if first["content"] != "http request" || first["op_ref"] != "0123456789abcdef" || first["op_outcome"] != "created" || first["status"] != float64(201) {
		t.Fatalf("unexpected filtered record: %v", first)
	}
	for _, dropped := range []string{"reason", "cause", "email", "token", "provider_body"} {
		if _, present := first[dropped]; present {
			t.Fatalf("disallowed field %q survived filter: %v", dropped, first)
		}
	}
	for _, idx := range []int{1, 2, 3, 4, 5, 6, 8, 10, 11, 12, 13, 14, 15, 16} {
		var entry map[string]any
		if err := json.Unmarshal([]byte(lines[idx]), &entry); err != nil {
			t.Fatalf("unmarshal line %d: %v", idx, err)
		}
		if entry["content"] != "redacted_log_message" {
			t.Fatalf("line %d was not redacted: %v", idx, entry)
		}
	}
	var slowEntry map[string]any
	if err := json.Unmarshal([]byte(lines[5]), &slowEntry); err != nil {
		t.Fatal(err)
	}
	if slowEntry["phase"] != "acquire" {
		t.Fatalf("allowed slow field dropped: %v", slowEntry)
	}
	var statEntry map[string]any
	if err := json.Unmarshal([]byte(lines[6]), &statEntry); err != nil {
		t.Fatal(err)
	}
	if statEntry["acquired"] != float64(1) {
		t.Fatalf("allowed stat field dropped: %v", statEntry)
	}
}

func TestNewWriterIdempotentAndInstallStderr(t *testing.T) {
	var buf bytes.Buffer
	first := safelog.NewWriter(logx.NewWriter(&buf))
	if second := safelog.NewWriter(first); second != first {
		t.Fatal("NewWriter wrapped an existing safe writer twice")
	}

	prevWriter := logx.Reset()
	t.Cleanup(func() {
		logx.SetWriter(prevWriter)
	})

	origOut, origErr := os.Stdout, os.Stderr
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout, os.Stderr = outW, errW
	t.Cleanup(func() {
		os.Stdout, os.Stderr = origOut, origErr
		_ = outR.Close()
		_ = outW.Close()
		_ = errR.Close()
		_ = errW.Close()
	})

	const marker = "stderr-private-marker@example.test"
	safelog.InstallStderr()
	logx.Infow("recovery_check", logx.Field("phase", "startup"), logx.Field("secret", marker))
	logx.Error("raw failure: " + marker)

	if err := outW.Close(); err != nil {
		t.Fatal(err)
	}
	if err := errW.Close(); err != nil {
		t.Fatal(err)
	}
	stdoutBytes, err := io.ReadAll(outR)
	if err != nil {
		t.Fatal(err)
	}
	stderrBytes, err := io.ReadAll(errR)
	if err != nil {
		t.Fatal(err)
	}
	if len(stdoutBytes) != 0 {
		t.Fatalf("InstallStderr wrote to stdout: %q", stdoutBytes)
	}
	stderrText := string(stderrBytes)
	if strings.Contains(stderrText, marker) {
		t.Fatalf("InstallStderr leaked marker to stderr: %s", stderrText)
	}
	if !strings.Contains(stderrText, `"content":"recovery_check"`) ||
		!strings.Contains(stderrText, `"phase":"startup"`) ||
		!strings.Contains(stderrText, `"content":"redacted_log_message"`) {
		t.Fatalf("InstallStderr did not emit sanitized logs on stderr: %s", stderrText)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestInstallConcurrentAndDefinedStringReason(t *testing.T) {
	type definedReason string
	var buf bytes.Buffer
	writer := safelog.NewWriter(logx.NewWriter(&buf))
	writer.Info("inbox_quarantined", logx.Field("reason", definedReason("invalid")))
	writer.Info("inbox_quarantined", logx.Field("reason", string(definedReason("invalid"))))
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2: %s", len(lines), buf.String())
	}
	if strings.Contains(lines[0], `"reason"`) {
		t.Fatalf("defined string unexpectedly passed string type check: %s", lines[0])
	}
	if !strings.Contains(lines[1], `"reason":"invalid"`) {
		t.Fatalf("converted string reason was dropped: %s", lines[1])
	}

	var captured syncBuffer
	prev := logx.Reset()
	t.Cleanup(func() { logx.SetWriter(prev) })
	logx.SetWriter(logx.NewWriter(&captured))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			safelog.Install()
		})
	}
	wg.Wait()
	logx.Infow("http request", logx.Field("method", "GET"), logx.Field("secret", "private-leak"))
	out := captured.String()
	if !strings.Contains(out, `"method":"GET"`) || strings.Contains(out, "private-leak") {
		t.Fatalf("concurrent Install lost custom writer or sanitization: %q", out)
	}
}

func TestWriterTightensMessagesCallerDurationAndStructuredFields(t *testing.T) {
	secrets := []string{
		"re_live_secret_999",
		"550e8400-e29b-41d4-a716-446655440000",
		"Bearer opaque123",
		"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.sig",
		"SELECT * FROM users",
		"127.0.0.1:8443",
	}

	var leaked bytes.Buffer
	writer := safelog.NewWriter(logx.NewWriter(&leaked))
	for _, secret := range secrets {
		writer.Info(secret)
		writer.Info("Got signal " + secret + ", shutting down...")
		writer.Info("http request",
			logx.Field("caller", secret),
			logx.Field("duration", secret),
			logx.Field("code", secret),
			logx.Field("grpc_code", secret),
			logx.Field("caller_kind", secret),
			logx.Field("access_reason", secret),
			logx.Field("op_outcome", secret),
			logx.Field("degraded", secret),
			logx.Field("peer", secret),
			logx.Field("phase", secret),
			logx.Field("outcome", secret),
			logx.Field("cause", secret),
			logx.Field("queue", secret),
			logx.Field("kind", secret),
			logx.Field("reason", secret),
			logx.Field("action", secret),
		)
	}
	writer.Info("http request",
		logx.Field("caller", "../web/server.go:1"),
		logx.Field("duration", "-4s"),
		logx.Field("grpc_code", "SecretCode"),
		logx.Field("code", "SecretCode"),
	)
	writer.Info("http request",
		logx.Field("caller", "web/.go:1"),
		logx.Field("duration", "0"),
	)
	writer.Info("http request",
		logx.Field("caller", "web/server.go:0"),
		logx.Field("duration", "1.ms"),
	)
	writer.Info("http request",
		logx.Field("caller", "web/server.go:1:2"),
		logx.Field("duration", "+4s"),
	)

	out := leaked.String()
	for _, forbidden := range append(secrets,
		"../web/server.go:1", "web/.go:1", "web/server.go:0", "web/server.go:1:2",
		"-4s", "1.ms", "+4s", "SecretCode",
	) {
		if strings.Contains(out, forbidden) {
			t.Fatalf("safe log writer leaked %q: %s", forbidden, out)
		}
	}
	for i, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal line %d: %v", i, err)
		}
		for _, field := range []string{
			"caller", "duration", "code", "grpc_code", "caller_kind", "access_reason",
			"op_outcome", "degraded", "peer", "phase", "outcome", "cause", "queue", "kind", "reason", "action",
		} {
			if _, ok := entry[field]; ok {
				t.Fatalf("line %d kept invalid field %q: %v", i, field, entry)
			}
		}
		if i < len(secrets)*3 && i%3 != 2 && entry["content"] != "redacted_log_message" {
			t.Fatalf("line %d failed to redact secret message: %v", i, entry)
		}
	}

	var valid bytes.Buffer
	okWriter := safelog.NewWriter(logx.NewWriter(&valid))
	validMessages := []string{
		"http request",
		"rpc",
		"rpc client",
		"river attempt",
		"audit_ready",
		"http_transport_error",
		"telemetry delivery failed",
		"Got signal terminated, shutting down...",
		"Got signal user defined signal 1, shutting down...",
		"Got signal 15, shutting down...",
		"Still alive after 4s, going to force kill the process...",
	}
	for _, msg := range validMessages {
		okWriter.Info(msg)
	}
	okWriter.Info("http request",
		logx.Field("caller", "web/server.go:465"),
		logx.Field("duration", "3.9ms"),
		logx.Field("code", "invalid_request"),
		logx.Field("grpc_code", "DeadlineExceeded"),
		logx.Field("cause", "42501"),
		logx.Field("kind", "mail_send_v1"),
		logx.Field("reason", "context canceled"),
		logx.Field("peer", "rates"),
		logx.Field("queue", "mail"),
	)
	okWriter.Info("river attempt",
		logx.Field("caller", "rpcclient/client.go:249"),
		logx.Field("duration", "0.2ms"),
		logx.Field("code", "PermissionDenied"),
		logx.Field("grpc_code", "OK"),
		logx.Field("cause", "40P01"),
		logx.Field("kind", "order_draft_expiry_v1"),
		logx.Field("reason", "payment_unconfirmed"),
	)
	for _, dur := range []string{"0.0ms", "100ms", "1000.0ms", "4s", "1m0s", "1µs"} {
		okWriter.Info("rpc", logx.Field("duration", dur))
	}
	for _, sqlstate := range []string{"57014", "23505", "40001", "57P01"} {
		okWriter.Info("notes postgres", logx.Field("cause", sqlstate))
	}

	validLines := strings.Split(strings.TrimSpace(valid.String()), "\n")
	wantLines := len(validMessages) + 2 + 6 + 4
	if len(validLines) != wantLines {
		t.Fatalf("got %d valid lines, want %d: %s", len(validLines), wantLines, valid.String())
	}
	for i, wantMsg := range validMessages {
		var entry map[string]any
		if err := json.Unmarshal([]byte(validLines[i]), &entry); err != nil {
			t.Fatalf("unmarshal valid message %d: %v", i, err)
		}
		if entry["content"] != wantMsg {
			t.Fatalf("valid message %d got %q, want %q", i, entry["content"], wantMsg)
		}
	}
	var rec1 map[string]any
	if err := json.Unmarshal([]byte(validLines[len(validMessages)]), &rec1); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"caller":    "web/server.go:465",
		"duration":  "3.9ms",
		"code":      "invalid_request",
		"grpc_code": "DeadlineExceeded",
		"cause":     "42501",
		"kind":      "mail_send_v1",
		"reason":    "context canceled",
		"peer":      "rates",
		"queue":     "mail",
	} {
		if rec1[k] != want {
			t.Fatalf("rec1[%q] = %v, want %q", k, rec1[k], want)
		}
	}
	var rec2 map[string]any
	if err := json.Unmarshal([]byte(validLines[len(validMessages)+1]), &rec2); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"caller":    "rpcclient/client.go:249",
		"duration":  "0.2ms",
		"code":      "PermissionDenied",
		"grpc_code": "OK",
		"cause":     "40P01",
		"kind":      "order_draft_expiry_v1",
		"reason":    "payment_unconfirmed",
	} {
		if rec2[k] != want {
			t.Fatalf("rec2[%q] = %v, want %q", k, rec2[k], want)
		}
	}
	for i, wantDur := range []string{"0.0ms", "100ms", "1000.0ms", "4s", "1m0s", "1µs"} {
		var entry map[string]any
		if err := json.Unmarshal([]byte(validLines[len(validMessages)+2+i]), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["duration"] != wantDur {
			t.Fatalf("duration entry %d got %v, want %q", i, entry["duration"], wantDur)
		}
	}
	for i, wantCause := range []string{"57014", "23505", "40001", "57P01"} {
		var entry map[string]any
		if err := json.Unmarshal([]byte(validLines[len(validMessages)+8+i]), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["cause"] != wantCause {
			t.Fatalf("cause entry %d got %v, want %q", i, entry["cause"], wantCause)
		}
	}
}
