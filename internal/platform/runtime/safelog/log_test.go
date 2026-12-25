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
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
)

func emit(t *testing.T, fn func(logx.Writer)) (string, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	fn(safelog.NewWriter(logx.NewWriter(&buf)))
	raw := strings.TrimSpace(buf.String())
	if raw == "" || strings.Contains(raw, "\n") {
		t.Fatalf("expected single log line, got %q", buf.String())
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		t.Fatalf("unmarshal log %q: %v", raw, err)
	}
	return raw, entry
}

func assertNoLeak(t *testing.T, raw string, forbidden ...string) {
	t.Helper()
	for _, secret := range forbidden {
		if strings.Contains(raw, secret) {
			t.Fatalf("safe log writer leaked %q: %s", secret, raw)
		}
	}
}

func TestWriterFiltersUnknownFieldsAndRawErrors(t *testing.T) {
	const (
		marker   = "private-marker@example.test"
		nested   = "nested-secret-marker"
		provider = "provider-body-marker"
	)

	t.Run("structured_info_keeps_allowlisted_and_drops_disallowed", func(t *testing.T) {
		raw, entry := emit(t, func(w logx.Writer) {
			w.Info("http request",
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
		})
		assertNoLeak(t, raw, marker, provider, "eyJsecret", `"email"`, `"token"`, `"provider_body"`)
		if entry["content"] != "http request" || entry["op_ref"] != "0123456789abcdef" || entry["op_outcome"] != "created" || entry["status"] != float64(201) {
			t.Fatalf("unexpected filtered record: %v", entry)
		}
		for _, dropped := range []string{"reason", "cause", "email", "token", "provider_body"} {
			if _, present := entry[dropped]; present {
				t.Fatalf("disallowed field %q survived filter: %v", dropped, entry)
			}
		}
	})

	t.Run("raw_errors_and_control_levels_redacted", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			write     func(logx.Writer)
			forbidden []string
		}{
			{
				name:      "bind_error",
				write:     func(w logx.Writer) { w.Error("listen tcp 127.0.0.1:8443: bind: address already in use") },
				forbidden: []string{"127.0.0.1", "8443", "address already in use"},
			},
			{
				name:      "wrapped_error_string",
				write:     func(w logx.Writer) { w.Error(fmt.Errorf("wrap: %w", errors.New(nested)).Error()) },
				forbidden: []string{nested},
			},
			{
				name:      "error_value",
				write:     func(w logx.Writer) { w.Error(errors.New(nested)) },
				forbidden: []string{nested},
			},
			{
				name:      "debug",
				write:     func(w logx.Writer) { w.Debug("debug: " + marker) },
				forbidden: []string{marker},
			},
			{
				name:      "stack",
				write:     func(w logx.Writer) { w.Stack("panic: " + marker) },
				forbidden: []string{marker},
			},
			{
				name:      "severe",
				write:     func(w logx.Writer) { w.Severe("fatal: " + marker) },
				forbidden: []string{marker},
			},
			{
				name:      "alert",
				write:     func(w logx.Writer) { w.Alert("alert: " + marker) },
				forbidden: []string{marker},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw, entry := emit(t, tc.write)
				assertNoLeak(t, raw, tc.forbidden...)
				if entry["content"] != "redacted_log_message" {
					t.Fatalf("entry was not redacted: %v", entry)
				}
			})
		}
	})

	t.Run("slow_and_stat_redact_message_but_preserve_safe_fields", func(t *testing.T) {
		slowRaw, slowEntry := emit(t, func(w logx.Writer) {
			w.Slow("slow: "+marker, logx.Field("secret", marker), logx.Field("phase", "acquire"))
		})
		assertNoLeak(t, slowRaw, marker, `"secret"`)
		if slowEntry["content"] != "redacted_log_message" || slowEntry["phase"] != "acquire" {
			t.Fatalf("unexpected slow entry: %v", slowEntry)
		}

		statRaw, statEntry := emit(t, func(w logx.Writer) {
			w.Stat("stat: "+marker, logx.Field("secret", marker), logx.Field("acquired", 1))
		})
		assertNoLeak(t, statRaw, marker, `"secret"`)
		if statEntry["content"] != "redacted_log_message" || statEntry["acquired"] != float64(1) {
			t.Fatalf("unexpected stat entry: %v", statEntry)
		}
	})

	t.Run("shutdown_lifecycle_messages", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			msg  string
			want string
		}{
			{"valid_signal", "Got signal terminated, shutting down...", "Got signal terminated, shutting down..."},
			{"invalid_signal", "Got signal " + marker + ", shutting down...", "redacted_log_message"},
			{"valid_force_kill_duration", "Still alive after 4s, going to force kill the process...", "Still alive after 4s, going to force kill the process..."},
			{"zero_duration", "Still alive after 0s, going to force kill the process...", "redacted_log_message"},
			{"negative_duration", "Still alive after -4s, going to force kill the process...", "redacted_log_message"},
			{"non_canonical_duration", "Still alive after 4.0s, going to force kill the process...", "redacted_log_message"},
			{"ip_in_duration_slot", "Still alive after 127.0.0.1, going to force kill the process...", "redacted_log_message"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw, entry := emit(t, func(w logx.Writer) { w.Info(tc.msg) })
				assertNoLeak(t, raw, marker, "127.0.0.1")
				if entry["content"] != tc.want {
					t.Fatalf("content = %v, want %q", entry["content"], tc.want)
				}
			})
		}
	})
}

func TestNewWriterIdempotentAndInstallStderr(t *testing.T) {
	var buf bytes.Buffer
	first := safelog.NewWriter(logx.NewWriter(&buf))
	if second := safelog.NewWriter(first); second != first {
		t.Fatal("NewWriter wrapped an existing safe writer twice")
	}

	t.Cleanup(safelog.Install)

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

func TestInstallConcurrentAndDefinedStringReason(t *testing.T) {
	t.Run("defined_string_type_dropped_until_converted", func(t *testing.T) {
		type definedReason string
		_, dropped := emit(t, func(w logx.Writer) {
			w.Info("inbox_quarantined", logx.Field("reason", definedReason("invalid")))
		})
		if _, present := dropped["reason"]; present {
			t.Fatalf("defined string unexpectedly passed string type check: %v", dropped)
		}
		_, kept := emit(t, func(w logx.Writer) {
			w.Info("inbox_quarantined", logx.Field("reason", string(definedReason("invalid"))))
		})
		if kept["reason"] != "invalid" {
			t.Fatalf("converted string reason was dropped: %v", kept)
		}
	})

	t.Run("concurrent_install_and_logging_preserves_override_and_sanitization", func(t *testing.T) {
		var captured safelogtest.Buffer
		t.Cleanup(safelog.InstallWriter(&captured))

		const (
			workers = 8
			iters   = 25
			secret  = "private-concurrent-leak"
		)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range iters {
					safelog.Install()
				}
			})
			wg.Go(func() {
				for range iters {
					logx.Infow("http request", logx.Field("method", "GET"), logx.Field("secret", secret))
				}
			})
		}
		wg.Wait()

		out := captured.String()
		if strings.Contains(out, secret) {
			t.Fatalf("concurrent Install leaked secret: %q", out)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != workers*iters {
			t.Fatalf("captured %d log lines, want %d", len(lines), workers*iters)
		}
		for i, line := range lines {
			if !strings.Contains(line, `"method":"GET"`) {
				t.Fatalf("line %d lost structured field: %q", i, line)
			}
		}
	})

	t.Run("safelogtest_capture_and_discard_restore_cleanly", func(t *testing.T) {
		outer := safelogtest.Capture(t)
		logx.Infow("http request", logx.Field("method", "GET"), logx.Field("secret", "outer-secret"))
		if got := outer.String(); !strings.Contains(got, `"method":"GET"`) || strings.Contains(got, "outer-secret") {
			t.Fatalf("outer capture = %q", got)
		}
		if string(outer.Bytes()) != outer.String() {
			t.Fatalf("Bytes() and String() diverged")
		}
		outer.Reset()
		if outer.String() != "" {
			t.Fatalf("Reset did not clear buffer: %q", outer.String())
		}

		t.Run("inner_discard", func(t *testing.T) {
			safelogtest.Discard(t)
			safelog.Install()
			safelog.InstallStderr()
			logx.Infow("http request", logx.Field("method", "POST"))
		})
		if outer.String() != "" {
			t.Fatalf("discarded log leaked to outer buffer: %q", outer.String())
		}

		safelog.InstallStderr()
		logx.Infow("http request", logx.Field("method", "DELETE"))
		if !strings.Contains(outer.String(), `"method":"DELETE"`) {
			t.Fatalf("outer capture was not restored after inner Discard or InstallStderr: %q", outer.String())
		}
	})

	t.Run("out_of_order_install_writer_restore_does_not_leak_dead_override", func(t *testing.T) {
		var w1, w2, w3 safelogtest.Buffer
		r1 := safelog.InstallWriter(&w1)
		r2 := safelog.InstallWriter(&w2)
		t.Cleanup(r2)
		t.Cleanup(r1)

		r1()
		logx.Infow("http request", logx.Field("method", "GET"))
		if w1.String() != "" || !strings.Contains(w2.String(), `"method":"GET"`) {
			t.Fatalf("restoring non-top override detached active top: w1=%q w2=%q", w1.String(), w2.String())
		}

		r2()
		r3 := safelog.InstallWriter(&w3)
		defer r3()
		safelog.Install()
		logx.Infow("http request", logx.Field("method", "PUT"))
		if w1.String() != "" || !strings.Contains(w3.String(), `"method":"PUT"`) {
			t.Fatalf("dead override leaked after out-of-order restore: w1=%q w3=%q", w1.String(), w3.String())
		}
	})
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
	checkedFields := []string{
		"caller", "duration", "code", "grpc_code", "caller_kind", "access_reason",
		"op_outcome", "degraded", "peer", "phase", "outcome", "cause", "queue", "kind", "reason", "action",
	}

	t.Run("secrets_redacted_and_dropped_across_fields", func(t *testing.T) {
		for _, secret := range secrets {
			rawMsg, msgEntry := emit(t, func(w logx.Writer) { w.Info(secret) })
			assertNoLeak(t, rawMsg, secret)
			if msgEntry["content"] != "redacted_log_message" {
				t.Fatalf("secret message %q not redacted: %v", secret, msgEntry)
			}

			rawSig, sigEntry := emit(t, func(w logx.Writer) { w.Info("Got signal " + secret + ", shutting down...") })
			assertNoLeak(t, rawSig, secret)
			if sigEntry["content"] != "redacted_log_message" {
				t.Fatalf("secret signal %q not redacted: %v", secret, sigEntry)
			}

			fields := make([]logx.LogField, 0, len(checkedFields))
			for _, key := range checkedFields {
				fields = append(fields, logx.Field(key, secret))
			}
			rawFields, fieldEntry := emit(t, func(w logx.Writer) { w.Info("http request", fields...) })
			assertNoLeak(t, rawFields, secret)
			for _, key := range checkedFields {
				if _, present := fieldEntry[key]; present {
					t.Fatalf("field %q kept secret %q: %v", key, secret, fieldEntry)
				}
			}
		}
	})

	t.Run("malformed_caller_duration_and_codes_dropped", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			fields    []logx.LogField
			forbidden []string
		}{
			{
				name: "traversal_negative_and_unknown_code",
				fields: []logx.LogField{
					logx.Field("caller", "../web/server.go:1"),
					logx.Field("duration", "-4s"),
					logx.Field("grpc_code", "SecretCode"),
					logx.Field("code", "SecretCode"),
				},
				forbidden: []string{"../web/server.go:1", "-4s", "SecretCode"},
			},
			{
				name: "dotfile_and_unitless_duration",
				fields: []logx.LogField{
					logx.Field("caller", "web/.go:1"),
					logx.Field("duration", "0"),
				},
				forbidden: []string{"web/.go:1"},
			},
			{
				name: "zero_line_and_trailing_dot_duration",
				fields: []logx.LogField{
					logx.Field("caller", "web/server.go:0"),
					logx.Field("duration", "1.ms"),
				},
				forbidden: []string{"web/server.go:0", "1.ms"},
			},
			{
				name: "extra_colon_and_plus_duration",
				fields: []logx.LogField{
					logx.Field("caller", "web/server.go:1:2"),
					logx.Field("duration", "+4s"),
				},
				forbidden: []string{"web/server.go:1:2", "+4s"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw, entry := emit(t, func(w logx.Writer) { w.Info("http request", tc.fields...) })
				assertNoLeak(t, raw, tc.forbidden...)
				for _, f := range tc.fields {
					if _, present := entry[f.Key]; present {
						t.Fatalf("kept invalid field %q: %v", f.Key, entry)
					}
				}
			})
		}
	})

	t.Run("valid_messages_preserved", func(t *testing.T) {
		for _, msg := range []string{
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
		} {
			_, entry := emit(t, func(w logx.Writer) { w.Info(msg) })
			if entry["content"] != msg {
				t.Fatalf("valid message got %v, want %q", entry["content"], msg)
			}
		}
	})

	t.Run("valid_structured_fields_preserved", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			msg  string
			want map[string]string
		}{
			{
				name: "http_request",
				msg:  "http request",
				want: map[string]string{
					"caller":    "web/server.go:465",
					"duration":  "3.9ms",
					"code":      "invalid_request",
					"grpc_code": "DeadlineExceeded",
					"cause":     "42501",
					"kind":      "mail_send_v1",
					"reason":    "context canceled",
					"peer":      "rates",
					"queue":     "mail",
				},
			},
			{
				name: "river_attempt",
				msg:  "river attempt",
				want: map[string]string{
					"caller":    "rpcclient/client.go:249",
					"duration":  "0.2ms",
					"code":      "PermissionDenied",
					"grpc_code": "OK",
					"cause":     "40P01",
					"kind":      "order_draft_expiry_v1",
					"reason":    "payment_unconfirmed",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fields := make([]logx.LogField, 0, len(tc.want))
				for k, v := range tc.want {
					fields = append(fields, logx.Field(k, v))
				}
				_, entry := emit(t, func(w logx.Writer) { w.Info(tc.msg, fields...) })
				for k, want := range tc.want {
					if entry[k] != want {
						t.Fatalf("entry[%q] = %v, want %q", k, entry[k], want)
					}
				}
			})
		}
	})

	t.Run("valid_durations_and_sqlstates_preserved", func(t *testing.T) {
		for _, dur := range []string{"0.0ms", "100ms", "1000.0ms", "4s", "1m0s", "1µs"} {
			_, entry := emit(t, func(w logx.Writer) { w.Info("rpc", logx.Field("duration", dur)) })
			if entry["duration"] != dur {
				t.Fatalf("duration %q got %v", dur, entry["duration"])
			}
		}
		for _, sqlstate := range []string{"57014", "23505", "40001", "57P01"} {
			_, entry := emit(t, func(w logx.Writer) { w.Info("notes postgres", logx.Field("cause", sqlstate)) })
			if entry["cause"] != sqlstate {
				t.Fatalf("cause %q got %v", sqlstate, entry["cause"])
			}
		}
	})
}
