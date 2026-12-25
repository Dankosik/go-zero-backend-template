package local

import (
	"context"
	"errors"
	"flag"
	"io"
	"math"
	"net/netip"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/trace"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	CallerReserve     = correlation.CallerReserve
	shutdownReserve   = 2 * time.Second
	maxDurationMillis = math.MaxInt64 / int64(time.Millisecond)
)

var errConfigFlag = errors.New("invalid configuration flag")

func ParseConfigFlag(name, defaultFile string, args []string) (string, error) {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultFile
	var sawFile bool
	flags.Func("f", "configuration file", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return errConfigFlag
		}
		sawFile = true
		file = value
		return nil
	})
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		return "", errConfigFlag
	}
	return file, nil
}

func WorkerContext(wait time.Duration) (context.Context, context.CancelFunc) {
	proc.Setup(proc.ShutdownConf{WaitTime: wait})
	return cancelOnStop(context.WithCancel(context.Background()))
}

func Startup(timeout time.Duration) (context.Context, context.CancelFunc) {
	return cancelOnStop(context.WithTimeout(context.Background(), timeout))
}

func cancelOnStop(ctx context.Context, cancel context.CancelFunc) (context.Context, context.CancelFunc) {
	select {
	case <-proc.Done():
		cancel()
		return ctx, cancel
	default:
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-proc.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

func ConfigureTrace() {
	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample())))
	}
	otel.SetTextMapPropagator(propagation.TraceContext{})
	redactTraceErrors()
}

func redactTraceErrors() {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		logx.Error("telemetry delivery failed")
	}))
}

type Config struct {
	Profile       string `yaml:"Profile"`
	ListenOn      string `yaml:"ListenOn"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
	MaxBytes      int64  `yaml:"MaxBytes"`
	MaxConcurrent int    `yaml:"MaxConcurrent"`
}

type Server struct {
	ListenOn           string `yaml:"ListenOn"`
	TimeoutMillis      int64  `yaml:"TimeoutMillis"`
	MaxBytes           int64  `yaml:"MaxBytes"`
	MaxConcurrent      int    `yaml:"MaxConcurrent"`
	ShutdownWaitMillis int64  `yaml:"ShutdownWaitMillis"`
}

func (c Config) Server() Server {
	return Server{
		ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis,
		MaxBytes: c.MaxBytes, MaxConcurrent: c.MaxConcurrent,
		ShutdownWaitMillis: 4000,
	}
}

type Peer struct {
	Target        string `yaml:"Target"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
}

var localAddress = netip.AddrFrom4([4]byte{127, 0, 0, 1})

func (c Config) Validate() error {
	if c.TimeoutMillis > 2000 {
		return errors.New("TimeoutMillis must be 100..2000")
	}
	listen, err := c.Server().validate()
	if err != nil {
		return err
	}
	if c.Profile != "local" || listen.Addr() != localAddress {
		return errors.New("require local profile and 127.0.0.1:port")
	}
	return nil
}

func (c Server) Validate() error {
	_, err := c.validate()
	return err
}

func (c Server) validate() (netip.AddrPort, error) {
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, err
	}
	switch {
	case c.ShutdownWaitMillis < shutdownReserve.Milliseconds() || c.ShutdownWaitMillis > maxDurationMillis:
		return netip.AddrPort{}, errors.New("invalid ShutdownWaitMillis duration")
	case c.TimeoutMillis < 100 || c.TimeoutMillis > c.ShutdownWaitMillis-shutdownReserve.Milliseconds():
		return netip.AddrPort{}, errors.New("require TimeoutMillis >= 100 and ShutdownWaitMillis >= TimeoutMillis + 2000")
	case c.MaxBytes < 256 || c.MaxBytes > 1<<20:
		return netip.AddrPort{}, errors.New("MaxBytes must be 256..1048576")
	case c.MaxConcurrent < 1 || c.MaxConcurrent > 1024:
		return netip.AddrPort{}, errors.New("MaxConcurrent must be 1..1024")
	}
	return listen, nil
}

func (p Peer) Validate(c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	target, err := endpoint.Listener(p.Target)
	if err != nil || target.Addr() != localAddress || p.Target == c.ListenOn {
		return errors.New("peer must use a distinct 127.0.0.1:port")
	}
	return p.validateTimeout(c.TimeoutMillis)
}

func (p Peer) ValidateServer(c Server) error {
	listen, err := c.validate()
	if err != nil {
		return err
	}
	host, port, err := endpoint.Target(p.Target)
	if err != nil {
		return err
	}
	if endpoint.SameTarget(listen, host, port) {
		return errors.New("peer must use a distinct address")
	}
	return p.validateTimeout(c.TimeoutMillis)
}

func (p Peer) validateTimeout(callerMillis int64) error {
	if p.TimeoutMillis < 25 || p.TimeoutMillis > callerMillis-CallerReserve.Milliseconds() {
		return errors.New("peer requires at least 25ms and a 50ms caller reserve")
	}
	return nil
}

func (c Config) Service(name string) service.ServiceConf {
	conf := c.Server().Service(name)
	conf.Mode = service.DevMode
	return conf
}

func (c Server) Service(name string) service.ServiceConf {
	return service.ServiceConf{
		Name:      name,
		Mode:      service.ProMode,
		Log:       logx.LogConf{Mode: "console", Encoding: "json", Level: "info"},
		Shutdown:  proc.ShutdownConf{WaitTime: time.Duration(c.ShutdownWaitMillis) * time.Millisecond},
		Telemetry: trace.Config{Disabled: true},
	}
}
