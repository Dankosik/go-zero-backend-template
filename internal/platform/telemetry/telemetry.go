package telemetry

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"math"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultExportInterval = 15 * time.Second
	exportTimeout         = time.Second
	defaultShutdownWait   = 500 * time.Millisecond
	maxCollectorResponse  = 64 << 10
	maxQueueSize          = 2048
	maxExportBatchSize    = 512
)

var ErrConfig = errors.New("telemetry_config")

type Config struct {
	Enabled          bool
	Endpoint         string
	CAFile           string
	SampleRatio      float64
	ExportIntervalMs int64
}

func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if _, _, err := endpoint.Target(c.Endpoint); err != nil || c.CAFile == "system" {
		return ErrConfig
	}
	if _, err := tlsroots.LoadFile(c.CAFile); err != nil {
		return ErrConfig
	}
	if math.IsNaN(c.SampleRatio) || c.SampleRatio <= 0 || c.SampleRatio > 1 {
		return ErrConfig
	}
	if c.ExportIntervalMs != 0 && (c.ExportIntervalMs < 100 || c.ExportIntervalMs > 60000) {
		return ErrConfig
	}
	return nil
}

type Runtime struct {
	tracerProvider *sdktrace.TracerProvider
	traceExporter  sdktrace.SpanExporter
	meterProvider  *sdkmetric.MeterProvider
	transport      *http.Transport
}

func Start(ctx context.Context, serviceName string, cfg Config) (*Runtime, error) {
	if !ValidServiceName(serviceName) {
		return nil, ErrConfig
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	local.ConfigureTrace()
	local.InstallSafeLogger()
	if !cfg.Enabled {
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
		otel.SetTracerProvider(tp)
		return &Runtime{tracerProvider: tp}, nil
	}
	roots, err := tlsroots.LoadFile(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig
	}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   500 * time.Millisecond,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    roots,
		},
		TLSHandshakeTimeout: 500 * time.Millisecond,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   exportTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	interval := defaultExportInterval
	if cfg.ExportIntervalMs > 0 {
		interval = time.Duration(cfg.ExportIntervalMs) * time.Millisecond
	}
	res := resource.NewSchemaless(
		attribute.String("service.name", serviceName),
		attribute.String("service.instance.id", newInstanceID()),
	)
	traceExp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(cfg.Endpoint),
		otlptracehttp.WithHTTPClient(client),
		otlptracehttp.WithTimeout(exportTimeout),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
		otlptracehttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, ErrConfig
	}
	metricExp, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpoint(cfg.Endpoint),
		otlpmetrichttp.WithHTTPClient(client),
		otlpmetrichttp.WithTimeout(exportTimeout),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{Enabled: false}),
		otlpmetrichttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exportTimeout)
		defer cancel()
		_ = traceExp.Shutdown(shutdownCtx)
		transport.CloseIdleConnections()
		return nil, ErrConfig
	}
	batchTimeout := min(interval, 2*time.Second)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
		sdktrace.WithBatcher(traceExp,
			sdktrace.WithMaxQueueSize(maxQueueSize),
			sdktrace.WithMaxExportBatchSize(maxExportBatchSize),
			sdktrace.WithBatchTimeout(batchTimeout),
			sdktrace.WithExportTimeout(exportTimeout),
		),
	)
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp,
			sdkmetric.WithInterval(interval),
			sdkmetric.WithTimeout(exportTimeout),
		)),
	)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	return &Runtime{tracerProvider: tp, traceExporter: traceExp, meterProvider: mp, transport: transport}, nil
}

func (r *Runtime) Shutdown(timeout time.Duration) error {
	if r == nil {
		return nil
	}
	if timeout <= 0 {
		timeout = defaultShutdownWait
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var metricsDone chan error
	if r.meterProvider != nil {
		metricsDone = make(chan error, 1)
		go func() { metricsDone <- r.meterProvider.Shutdown(ctx) }()
	}
	var err error
	if r.tracerProvider != nil {
		err = r.tracerProvider.Shutdown(ctx)
		if err != nil && r.traceExporter != nil {
			err = errors.Join(err, r.traceExporter.Shutdown(ctx))
		}
	}
	if metricsDone != nil {
		err = errors.Join(<-metricsDone, err)
	}
	if r.transport != nil {
		r.transport.CloseIdleConnections()
	}
	return err
}

func ValidServiceName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

func newInstanceID() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}
