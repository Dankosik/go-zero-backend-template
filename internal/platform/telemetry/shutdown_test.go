package telemetry_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/telemetry"
)

func TestShutdownStopsBothExporters(t *testing.T) {
	for _, blocked := range []string{"metrics", "traces"} {
		t.Run(blocked, func(t *testing.T) {
			saveGlobals(t)
			var metrics, traces atomic.Int32
			disconnected := make(chan struct{}, 1)
			traceArrived := make(chan struct{}, 1)
			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if n, err := io.Copy(io.Discard, r.Body); err != nil || n == 0 {
					t.Error("empty OTLP request")
					return
				}
				switch r.URL.Path {
				case "/v1/metrics":
					metrics.Add(1)
				case "/v1/traces":
					if traces.Add(1) == 1 {
						traceArrived <- struct{}{}
					}
				default:
					t.Errorf("unknown OTLP path %q", r.URL.Path)
				}
				if r.URL.Path == "/v1/"+blocked {
					select {
					case <-r.Context().Done():
						select {
						case disconnected <- struct{}{}:
						default:
						}
					case <-time.After(3 * time.Second):
						t.Error("collector request survived shutdown")
					}
				}
			}))
			srv.StartTLS()
			rt, err := telemetry.Start(t.Context(), "sample", telemetry.Config{
				Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "https://"),
				CAFile: writeCertPEM(t, srv.Certificate()), SampleRatio: 1, ExportIntervalMs: 60_000,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })
			counter, err := otel.Meter("sample").Int64Counter("probe")
			if err != nil {
				t.Fatal(err)
			}
			counter.Add(t.Context(), 1)
			_, span := otel.Tracer("sample").Start(t.Context(), "pending")
			span.End()
			start := time.Now()
			err = rt.Shutdown(250 * time.Millisecond)
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 750*time.Millisecond {
				t.Errorf("expected bounded shutdown deadline, got %v in %v", err, time.Since(start))
			}
			if again := rt.Shutdown(time.Second); !errors.Is(again, context.DeadlineExceeded) {
				t.Errorf("second shutdown lost original failure: %v", again)
			}
			if metrics.Load() != 1 || traces.Load() != 1 {
				t.Errorf("shutdown exports before return: metrics=%d traces=%d", metrics.Load(), traces.Load())
				select {
				case <-traceArrived:
					t.Logf("shutdown exports after return: metrics=%d traces=%d", metrics.Load(), traces.Load())
				case <-time.After(2 * time.Second):
					t.Error("no shutdown export of queued trace")
				}
			}
			select {
			case <-disconnected:
			case <-time.After(250 * time.Millisecond):
				t.Error("collector request survived shutdown")
			}
		})
	}
}
