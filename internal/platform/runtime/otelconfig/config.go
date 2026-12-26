package otelconfig

import (
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

func ConfigureTrace() {
	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample())))
	}
	otel.SetTextMapPropagator(propagation.TraceContext{})
	redactTraceErrors()
}

func redactTraceErrors() {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		slog.Error("telemetry delivery failed")
	}))
}

func MetricViews() []sdkmetric.View {
	buckets := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	return []sdkmetric.View{
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "http.server.request.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.HTTPRequestMethodKey,
					semconv.HTTPRouteKey,
					semconv.HTTPResponseStatusCodeKey,
					semconv.ErrorTypeKey,
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "rpc.server.call.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.RPCSystemNameKey,
					semconv.RPCMethodKey,
					semconv.RPCStatusCodeKey,
					semconv.ErrorTypeKey,
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "rpc.client.call.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.RPCSystemNameKey,
					semconv.RPCMethodKey,
					semconv.RPCStatusCodeKey,
					semconv.ErrorTypeKey,
					attribute.Key("rpc.peer"),
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
	}
}
