package local

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/trace"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"gopkg.in/yaml.v2"
)

const CallerReserve = 50 * time.Millisecond

func Load(file string, config any) error {
	switch strings.ToLower(filepath.Ext(file)) {
	case ".yaml", ".yml":
	default:
		return conf.Load(file, config)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.SetStrict(true)
	var fields map[string]any
	if err := dec.Decode(&fields); err != nil || fields == nil || dec.Decode(new(any)) != io.EOF {
		return fmt.Errorf("%s: expected one YAML mapping with unique keys", file)
	}
	seen := make(map[string]bool)
	for name, value := range fields {
		key := strings.ToLower(name)
		if seen[key] || key == "peer" && duplicateTarget(value) {
			return fmt.Errorf("%s: expected unique configuration fields ignoring case", file)
		}
		seen[key] = true
	}
	return conf.LoadFromYamlBytes(data, config)
}

func WorkerContext(wait time.Duration) (context.Context, context.CancelFunc) {
	proc.Setup(proc.ShutdownConf{WaitTime: wait})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-proc.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func duplicateTarget(value any) bool {
	peer, _ := value.(map[any]any)
	found := false
	for field := range peer {
		name, _ := field.(string)
		if strings.EqualFold(name, "Target") {
			if found {
				return true
			}
			found = true
		}
	}
	return false
}

func StartWorkerTrace(name string) func() {
	trace.StartAgent(trace.Config{Name: name})
	RedactTraceErrors()
	return trace.StopAgent
}

func RedactTraceErrors() {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		logx.Error("telemetry delivery failed")
	}))
}

type Config struct {
	Profile       string
	ListenOn      string
	TimeoutMillis int64
	MaxBytes      int64
	MaxConcurrent int
}

type Peer struct {
	Target        string
	TimeoutMillis int64
}

func loopback(address string) bool {
	a, err := netip.ParseAddrPort(address)
	return err == nil && a.Addr() == netip.MustParseAddr("127.0.0.1") && a.Port() != 0 && a.String() == address
}

func (c Config) Validate() error {
	switch {
	case c.Profile != "local" || !loopback(c.ListenOn):
		return errors.New("require local profile and 127.0.0.1:port")
	case c.TimeoutMillis < 100 || c.TimeoutMillis > 2000:
		return errors.New("TimeoutMillis must be 100..2000")
	case c.MaxBytes < 256 || c.MaxBytes > 1<<20:
		return errors.New("MaxBytes must be 256..1048576")
	case c.MaxConcurrent < 1 || c.MaxConcurrent > 1024:
		return errors.New("MaxConcurrent must be 1..1024")
	}
	return nil
}

func (p Peer) Validate(c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if !loopback(p.Target) || p.Target == c.ListenOn {
		return errors.New("peer must use a distinct 127.0.0.1:port")
	}
	if p.TimeoutMillis < 25 || p.TimeoutMillis > c.TimeoutMillis-CallerReserve.Milliseconds() {
		return errors.New("peer requires at least 25ms and a 50ms caller reserve")
	}
	return nil
}

func (c Config) Service(name string) service.ServiceConf {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return service.ServiceConf{
		Name: name, Mode: service.DevMode,
		Log:      logx.LogConf{Mode: "console", Encoding: "json", Level: "info"},
		Shutdown: proc.ShutdownConf{WaitTime: 4 * time.Second},
	}
}
