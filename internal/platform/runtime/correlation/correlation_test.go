package correlation_test

import (
	"testing"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

func TestParseTraceparentMatchesOTelExtractor(t *testing.T) {
	cases := []string{
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-00",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-02",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-03",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-04",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-ff",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-0A",
		"00-00000000000000000000000000000000-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567_01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01-extra",
		"",
		"invalid",
	}
	for _, raw := range cases {
		got := correlation.ParseTraceparent(raw)
		var want trace.SpanContext
		if len(raw) == 55 && raw[:3] == "00-" {
			want = trace.SpanContextFromContext(
				propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": raw}),
			)
		}
		if !got.Equal(want) {
			t.Errorf("ParseTraceparent(%q) = %+v, want %+v", raw, got, want)
		}
	}
}
