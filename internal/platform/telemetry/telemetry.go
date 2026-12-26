package telemetry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"sync"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/runtime/otelconfig"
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
	Enabled          bool    `yaml:"Enabled"`
	Endpoint         string  `yaml:"Endpoint"`
	CAFile           string  `yaml:"CAFile"`
	SampleRatio      float64 `yaml:"SampleRatio"`
	ExportIntervalMs int64   `yaml:"ExportIntervalMs"`
}

func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	_, err := c.validateAndLoadRoots()
	return err
}

func (c Config) validateAndLoadRoots() (*x509.CertPool, error) {
	if _, _, err := endpoint.Target(c.Endpoint); err != nil {
		return nil, fmt.Errorf("%w: invalid Endpoint", ErrConfig)
	}
	if c.CAFile == "system" {
		return nil, fmt.Errorf("%w: CAFile requires explicit trust roots", ErrConfig)
	}
	if math.IsNaN(c.SampleRatio) || c.SampleRatio <= 0 || c.SampleRatio > 1 {
		return nil, fmt.Errorf("%w: SampleRatio must be in (0, 1]", ErrConfig)
	}
	if c.ExportIntervalMs != 0 && (c.ExportIntervalMs < 100 || c.ExportIntervalMs > 60000) {
		return nil, fmt.Errorf("%w: ExportIntervalMs must be 0 or 100..60000", ErrConfig)
	}
	roots, err := tlsroots.LoadFile(c.CAFile)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot load CAFile", ErrConfig)
	}
	return roots, nil
}

type Runtime struct {
	shutdownOnce               sync.Once
	shutdownErr                error
	tracerProvider             *sdktrace.TracerProvider
	traceExporter              sdktrace.SpanExporter
	meterProvider              *sdkmetric.MeterProvider
	unregisterRuntimeObservers func()
	client                     *http.Client
}

func Start(ctx context.Context, serviceName string, cfg Config) (*Runtime, error) {
	if !ValidServiceName(serviceName) {
		return nil, fmt.Errorf("%w: invalid service name", ErrConfig)
	}
	if !cfg.Enabled {
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
		otel.SetTracerProvider(tp)
		otelconfig.ConfigureTrace()
		return &Runtime{tracerProvider: tp}, nil
	}
	roots, err := cfg.validateAndLoadRoots()
	if err != nil {
		return nil, err
	}
	rt := &Runtime{client: newCollectorClient(roots)}
	if err := rt.startExport(ctx, serviceName, cfg); err != nil {
		_ = rt.shutdown(context.WithoutCancel(ctx), exportTimeout)
		return nil, err
	}
	otel.SetTracerProvider(rt.tracerProvider)
	otelconfig.ConfigureTrace()
	otel.SetMeterProvider(rt.meterProvider)
	return rt, nil
}

func newCollectorClient(roots *x509.CertPool) *http.Client {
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
	return &http.Client{
		Transport: transport,
		Timeout:   exportTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (r *Runtime) startExport(ctx context.Context, serviceName string, cfg Config) error {
	interval := defaultExportInterval
	if cfg.ExportIntervalMs > 0 {
		interval = time.Duration(cfg.ExportIntervalMs) * time.Millisecond
	}
	res := resource.NewSchemaless(
		semconv.ServiceName(serviceName),
		semconv.ServiceInstanceID(uuid.New().String()),
	)
	traceExp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(cfg.Endpoint),
		otlptracehttp.WithHTTPClient(r.client),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
		otlptracehttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		return fmt.Errorf("%w: trace exporter initialization failed", ErrConfig)
	}
	r.traceExporter = traceExp
	batchTimeout := min(interval, 2*time.Second)
	r.tracerProvider = sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
		sdktrace.WithBatcher(traceExp,
			sdktrace.WithMaxQueueSize(maxQueueSize),
			sdktrace.WithMaxExportBatchSize(maxExportBatchSize),
			sdktrace.WithBatchTimeout(batchTimeout),
			sdktrace.WithExportTimeout(exportTimeout),
		),
	)

	metricExp, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpoint(cfg.Endpoint),
		otlpmetrichttp.WithHTTPClient(r.client),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{Enabled: false}),
		otlpmetrichttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		return fmt.Errorf("%w: metric exporter initialization failed", ErrConfig)
	}
	r.meterProvider = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithView(otelconfig.MetricViews()...),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp,
			sdkmetric.WithInterval(interval),
			sdkmetric.WithTimeout(exportTimeout),
			sdkmetric.WithProducer(NewSchedulerLatencyProducer()),
		)),
	)
	r.unregisterRuntimeObservers, err = ObserveRuntime(r.meterProvider)
	if err != nil {
		return fmt.Errorf("%w: runtime metric registration failed", ErrConfig)
	}
	return nil
}

func (r *Runtime) Shutdown(timeout time.Duration) error {
	if r == nil {
		return nil
	}
	r.shutdownOnce.Do(func() { r.shutdownErr = r.shutdown(context.Background(), timeout) })
	return r.shutdownErr
}

func (r *Runtime) shutdown(parent context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = defaultShutdownWait
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	var wg sync.WaitGroup
	var metricErr error
	if r.meterProvider != nil {
		wg.Go(func() {
			metricErr = r.meterProvider.Shutdown(ctx)
		})
	}
	var err error
	if r.tracerProvider != nil {
		err = r.tracerProvider.Shutdown(ctx)
		if err != nil && r.traceExporter != nil {
			err = errors.Join(err, r.traceExporter.Shutdown(ctx))
		}
	}
	wg.Wait()
	if r.unregisterRuntimeObservers != nil {
		r.unregisterRuntimeObservers()
	}
	err = errors.Join(metricErr, err)
	if r.client != nil {
		r.client.CloseIdleConnections()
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
