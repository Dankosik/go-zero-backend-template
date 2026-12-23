package safelog_test

import (
	"bytes"
	"encoding/json"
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
	if len(lines) != 14 {
		t.Fatalf("got %d log lines, want 14: %s", len(lines), out)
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
	for _, idx := range []int{1, 2, 3, 4, 5, 6} {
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

func TestWriterShutdownDurationFilter(t *testing.T) {
	cases := []struct {
		value  string
		retain bool
	}{
		{"4s", true},
		{"5.5s", true},
		{"1m0s", true},
		{"100ms", true},
		{"1µs", true},
		{"0s", false},
		{"4.0s", false},
		{"abc", false},
		{"4foo", false},
		{"1.2.3", false},
		{"-4s", false},
		{"127.0.0.1", false},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			var buf bytes.Buffer
			writer := safelog.NewWriter(logx.NewWriter(&buf))
			msg := "Still alive after " + tc.value + ", going to force kill the process..."
			writer.Info(msg)

			var entry struct {
				Content string `json:"content"`
			}
			if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
				t.Fatalf("unmarshal log line %q: %v", buf.String(), err)
			}
			want := "redacted_log_message"
			if tc.retain {
				want = msg
			}
			if entry.Content != want {
				t.Fatalf("duration %q content = %q, want %q", tc.value, entry.Content, want)
			}
		})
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
