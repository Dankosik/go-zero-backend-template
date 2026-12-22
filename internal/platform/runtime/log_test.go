package local_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/runtime"
)

func TestSafeLogWriterFiltersUnknownFieldsAndRawErrors(t *testing.T) {
	const marker = "private-marker@example.test"
	var buf bytes.Buffer
	writer := local.NewSafeLogWriter(logx.NewWriter(&buf))

	writer.Info("http request",
		logx.Field("method", "POST"),
		logx.Field("route", "/v1/invitations/:id"),
		logx.Field("status", 201),
		logx.Field("op_ref", "0123456789abcdef"),
		logx.Field("op_outcome", "created"),
		logx.Field("email", marker),
		logx.Field("token", "Bearer eyJsecret"),
		logx.Field("reason", marker),
	)
	writer.Error("listen tcp 127.0.0.1:8443: bind: address already in use")
	writer.Info("Got signal terminated, shutting down...")
	writer.Info("Got signal " + marker + ", shutting down...")
	writer.Info("Still alive after 4s, going to force kill the process...")
	writer.Info("Still alive after 127.0.0.1, going to force kill the process...")
	writer.Stack("panic: " + marker)
	writer.Severe("fatal: " + marker)
	writer.Alert("alert: " + marker)

	out := buf.String()
	for _, forbidden := range []string{marker, "eyJsecret", "127.0.0.1", "8443", "address already in use", `"email"`, `"token"`} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("safe log writer leaked %q: %s", forbidden, out)
		}
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 9 {
		t.Fatalf("got %d log lines, want 9: %s", len(lines), out)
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
	if _, present := first["reason"]; present {
		t.Fatalf("invalid reason value survived filter: %v", first)
	}
	var second map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}
	if second["content"] != "redacted_log_message" {
		t.Fatalf("raw bind error was not redacted: %v", second)
	}
}

func TestSafeLogWriterShutdownDurationFilter(t *testing.T) {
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
			writer := local.NewSafeLogWriter(logx.NewWriter(&buf))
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
